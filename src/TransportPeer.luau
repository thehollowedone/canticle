--!strict

local Config = if script
    then require(script.Parent.TransportConfig)
    else require("./TransportConfig")
local Frame = if script then require(script.Parent.TransportFrame) else require("./TransportFrame")
local Compression = if script
    then require(script.Parent.TransportCompression)
    else require("./TransportCompression")
local Egress = if script
    then require(script.Parent.TransportEgress)
    else require("./TransportEgress")

local Callbacks = if script
    then require(script.Parent.TransportCallbacks)
    else require("./TransportCallbacks")

local Peer = {}
local Impl = {}
Impl.__index = Impl
local U32 = 4294967295
local SEQUENCE_HALF_RANGE = math.floor(U32 / 2)

type Route = {
    id: number,
    lane: string,
    maximumFrameBytes: number,
    maximumPayloadBytes: number,
    maximumExpandedBytes: number,
    maximumBatchItems: number,
    maximumBatchItemBytes: number,
    maximumOutstandingRequests: number,
    maximumRequestBytes: number,
    allowBatch: boolean,
    allowCompactBatch: boolean,
    allowOutboundCompression: boolean,
    schemaFingerprint: number?,
    responseFingerprint: number?,
    compressionPolicy: any,
}
type PendingRequest = { route: number, deadline: number, callback: (...any) -> ...any }
type Listener = { callback: (...any) -> ...any }
type BatchListener = { codec: any, callback: (...any) -> ...any }
type QueuedFrame = { raw: number, frame: buffer, carrier: string? }
type PeerData = {
    epoch: number,
    routes: { [number]: Route },
    sendReliable: (buffer) -> (),
    sendUnreliable: ((buffer) -> ())?,
    admit: any,
    attempt: ((number, string) -> (boolean, string?))?,
    attempting: boolean,
    compressor: any,
    compressionPolicy: any,
    metrics: any,
    egress: any,
    permitOutboundCompression: boolean,
    clock: () -> number,
    maxRequests: number,
    maxTimeout: number,
    sentR: number,
    sentU: number,
    recvR: number,
    recvU: number,
    sentRoutes: { [number]: number },
    recvRoutes: { [number]: number },
    maximumInboundFrameBytes: number,
    maximumQueuedBytes: number,
    maximumQueuedFrames: number,
    maximumReceiveFramesPerStep: number,
    ingressPacketCapacity: number,
    ingressPacketRefill: number,
    ingressPacketTokens: number,
    ingressPacketLast: number?,
    nextRequest: number,
    requests: { [number]: PendingRequest? },
    requestCount: number,
    routeRequests: { [number]: number? },
    listeners: { [number]: Listener? },
    batchListeners: { [number]: BatchListener? },
    cancelListeners: { [number]: Listener? },
    sending: boolean,
    receiving: boolean,
    receiveOperation: any,
    receiveQueue: { [number]: QueuedFrame? },
    receiveQueueHead: number,
    receiveQueueTail: number,
    receiveQueueBytes: number,
    destroyed: boolean,
    queuedUnreliableFrames: number,
    queuedUnreliableBytes: number,
    reserveQueueFrames: number,
    reserveQueueBytes: number,
    terminalReason: string?,
    onTerminate: any,
    receiveRemaining: number,
    acquireReceiveWork: (() -> boolean)?,
    ingressReliableReserve: number,
}
export type PeerState = typeof(setmetatable({} :: PeerData, Impl))

local function isBuffer(value: any): boolean
    return typeof(value) == "buffer"
end

local function finite(value: any): boolean
    return type(value) == "number" and value == value and value ~= math.huge and value ~= -math.huge
end

local function nextSequence(self: PeerState, routeId: number): number
    local current = self.sentRoutes[routeId] or 0
    return if current >= U32 then 1 else current + 1
end

local function laneIs(lane: any, expected: string): boolean
    return lane == expected
end

local function safe(fn: any, ...): (boolean, ...any)
    return pcall(fn, ...)
end

local function metric(self: any, name: string, ...)
    local metrics = self.metrics
    local fn = metrics and metrics[name]

    if type(fn) == "function" then
        Callbacks.synchronous(fn, metrics, ...)
    end
end

function Peer.new(options: any): PeerState
    local config, err = Config.peer(options)
    assert(config, err)
    assert(type(config.sendReliable) == "function", "reliable sender required")
    assert(config.attempt == nil or type(config.attempt) == "function", "invalid attempt gate")
    local routes: { [number]: Route } = {}
    local maximumInboundFrameBytes = 0

    for _, route in ipairs(config.routes) do
        routes[route.id] = route
        maximumInboundFrameBytes = math.max(maximumInboundFrameBytes, route.maximumFrameBytes)
    end

    local clock: () -> number = config.clock or os.clock
    local data: PeerData = {
        epoch = config.epoch,
        routes = routes,
        sendReliable = config.sendReliable,
        sendUnreliable = config.sendUnreliable,
        admit = config.admit,
        attempt = config.attempt,
        attempting = false,
        compressor = config.compressor,
        compressionPolicy = config.compressionPolicy,
        permitOutboundCompression = config.permitOutboundCompression == true,
        metrics = config.metrics,
        egress = nil,
        clock = clock,
        maxRequests = config.maximumOutstandingRequests,
        maxTimeout = config.maximumRequestTimeout,
        sentR = 0,
        sentU = 0,
        recvR = 0,
        recvU = 0,
        sentRoutes = {},
        recvRoutes = {},
        maximumInboundFrameBytes = maximumInboundFrameBytes,
        maximumQueuedBytes = config.maximumQueuedReceiveBytes,
        maximumQueuedFrames = config.maximumQueuedFrames,
        maximumReceiveFramesPerStep = config.maximumReceiveFramesPerStep,
        ingressPacketCapacity = config.ingressPackets.capacity,
        ingressPacketRefill = config.ingressPackets.refillPerSecond,
        ingressPacketTokens = config.ingressPackets.capacity,
        ingressPacketLast = nil,
        nextRequest = 0,
        requests = {},
        requestCount = 0,
        routeRequests = {},
        listeners = {},
        batchListeners = {},
        cancelListeners = {},
        sending = false,
        receiving = false,
        receiveOperation = nil,
        receiveQueue = {},
        receiveQueueHead = 1,
        receiveQueueTail = 0,
        receiveQueueBytes = 0,
        destroyed = false,
        queuedUnreliableFrames = 0,
        queuedUnreliableBytes = 0,
        reserveQueueFrames = config.receiveQueueReliableReserve.frames,
        reserveQueueBytes = config.receiveQueueReliableReserve.bytes,
        terminalReason = nil,
        onTerminate = config.onTerminate,
        receiveRemaining = config.maximumReceiveFramesPerStep,
        acquireReceiveWork = config.acquireReceiveWork,
        ingressReliableReserve = config.ingressReliableReserve,
    }
    local value: PeerState = setmetatable(data, Impl)

    if config.egress then
        value.egress = Egress.new(config.egress, clock, function(event, bytes)
            metric(value, "egress", event, bytes)
        end, function(reason: string)
            value:_terminate(reason)
        end, config.serverEgressBudget)
    end

    return value
end

local function queuedFrames(self: any): number
    return math.max(0, self.receiveQueueTail - self.receiveQueueHead + 1)
end

function Impl._drainReceiveQueue(self: PeerState, limit: number)
    local processed = 0

    while
        not self.destroyed
        and processed < limit
        and self.receiveRemaining > 0
        and self.receiveQueueHead <= self.receiveQueueTail
    do
        local acquire: (() -> boolean)? = self.acquireReceiveWork

        if acquire and not acquire() then
            break
        end

        local head = self.receiveQueueHead
        local queued = self.receiveQueue[head]

        if not queued then
            self:_terminate("receive_queue_invalid")
            break
        end
        self.receiveQueue[head] = nil
        self.receiveQueueHead = head + 1
        self.receiveQueueBytes -= queued.raw
        if queued.carrier == "unreliable" then
            self.queuedUnreliableFrames -= 1
            self.queuedUnreliableBytes -= queued.raw
        end
        self.receiveRemaining -= 1
        local queuedCalled = safe(self._receiveNow, self, queued.frame, queued.carrier)
        processed += 1
        if not queuedCalled then
            self:_terminate("receive_failed")
        end
    end

    if self.destroyed or self.receiveQueueHead > self.receiveQueueTail then
        table.clear(self.receiveQueue)
        self.receiveQueueHead = 1
        self.receiveQueueTail = 0
        self.receiveQueueBytes = 0
        self.queuedUnreliableFrames = 0
        self.queuedUnreliableBytes = 0
    elseif self.receiveQueueHead > self.maximumQueuedFrames then
        local tail = self.receiveQueueTail
        local nextTail = 0

        for index = self.receiveQueueHead, tail do
            nextTail += 1
            self.receiveQueue[nextTail] = self.receiveQueue[index]
            self.receiveQueue[index] = nil
        end
        self.receiveQueueHead = 1
        self.receiveQueueTail = nextTail
    end
    metric(self, "retained", queuedFrames(self), self.requestCount)
    return processed
end

local function bindListener<T>(listeners: { [number]: T? }, route: number, entry: T): () -> ()
    listeners[route] = entry
    return function()
        if listeners[route] == entry then
            listeners[route] = nil
        end
    end
end

function Impl.onCancel(self: PeerState, route: number, fn: any): () -> ()
    assert(
        not self.destroyed
            and self.routes[route]
            and self.routes[route].lane == "request"
            and type(fn) == "function",
        "invalid cancel listener"
    )
    local entry: Listener = { callback = fn }
    return bindListener(self.cancelListeners, route, entry)
end

function Impl.on(self: PeerState, route: number, fn: any): () -> ()
    assert(not self.destroyed and self.routes[route] and type(fn) == "function", "invalid listener")
    local entry: Listener = { callback = fn }
    return bindListener(self.listeners, route, entry)
end

function Impl.onBatchValues(self: PeerState, route: number, codec: any, fn: any): () -> ()
    local config = self.routes[route]
    assert(
        not self.destroyed
            and config
            and config.allowBatch == true
            and (config.lane == "reliable" or config.lane == "bulk")
            and type(codec) == "table"
            and type(codec.decodeBatch) == "function"
            and (config.allowCompactBatch ~= true or type(codec.decodeCompactBatch) == "function")
            and (config.schemaFingerprint == nil or config.schemaFingerprint == codec.fingerprint)
            and type(fn) == "function",
        "invalid batch listener"
    )
    local entry: BatchListener = { codec = codec, callback = fn }
    return bindListener(self.batchListeners, route, entry)
end

function Impl._finishRequest(
    self: PeerState,
    requestId: number,
    event: string,
    success: boolean,
    payload: buffer?,
    reason: string?
): boolean
    local pending = self.requests[requestId]

    if not pending then
        return false
    end
    self.requests[requestId] = nil
    self.requestCount -= 1
    local count = math.max(0, (self.routeRequests[pending.route] or 1) - 1)
    self.routeRequests[pending.route] = if count > 0 then count else nil
    metric(self, "request", event)
    Callbacks.synchronous(pending.callback, success, payload, reason)
    return true
end

function Impl._checkRequest(self: PeerState, requestId: number, pending: PendingRequest?): string?
    if not pending or self.requests[requestId] ~= pending then
        return if self.destroyed then "destroyed" else "request_settled"
    end

    local called, now = safe(self.clock)
    if self.requests[requestId] ~= pending then
        return if self.destroyed then "destroyed" else "request_settled"
    end
    if not called or not finite(now) then
        return "clock_failed"
    end
    if now >= pending.deadline then
        self:_finishRequest(requestId, "timeout", false, nil, "timeout")
        return "timeout"
    end
    return nil
end

local function responseBlockReason(
    self: PeerState,
    requestId: number,
    pending: PendingRequest?
): string?
    local reason = self:_checkRequest(requestId, pending)
    if reason == "request_settled" or reason == "timeout" then
        metric(self, "request", "late")
        return "late_response"
    end
    return reason
end

-- Each active receive has one library-owned worker and one waiting caller.
-- Preserve synchronous/yielding results without owning the caller's later work.
function Impl._runReceive(self: PeerState, callback: () -> (boolean, string?)): (boolean, string?)
    local operation: any = {
        waiter = coroutine.running(),
        waiting = false,
        driving = true,
    }
    self.receiveOperation = operation
    self.receiving = true
    local function complete(accepted: boolean, reason: string?)
        if operation.accepted ~= nil then
            return
        end
        operation.accepted = accepted
        operation.reason = reason
        if self.receiveOperation == operation then
            self.receiveOperation = nil
            self.receiving = false
        end

        if operation.waiting and not operation.driving then
            local waiter = operation.waiter
            local function wake()
                if coroutine.status(waiter) == "suspended" then
                    coroutine.resume(waiter)
                end
            end

            if script then
                task.defer(wake)
            else
                wake()
            end
        end
    end
    operation.complete = complete
    local worker = coroutine.create(function()
        local called, accepted, reason = pcall(callback)

        if called then
            complete(accepted, reason)
        else
            self:_terminate("receive_failed")
        end
    end)
    operation.worker = worker
    local yielded = table.pack(coroutine.resume(worker))
    operation.driving = false
    while operation.accepted == nil do
        if not yielded[1] then
            self:_terminate("receive_failed")
            break
        end
        operation.waiting = true
        local resumed = table.pack(coroutine.yield(table.unpack(yielded, 2, yielded.n)))
        operation.waiting = false
        if operation.accepted == nil then
            operation.driving = true
            yielded = table.pack(coroutine.resume(worker, table.unpack(resumed, 1, resumed.n)))
            operation.driving = false
        end
    end
    -- Self-termination may occur before the worker yields back to this driver.
    -- Closing only the library worker leaves caller cleanup free to run.
    if self.destroyed then
        Callbacks.cancel(worker)
    end

    return operation.accepted, operation.reason
end

function Impl._terminate(self: PeerState, reason: string)
    if self.destroyed then
        return
    end
    self.destroyed = true
    self.terminalReason = reason
    local operation = self.receiveOperation
    self.receiveOperation = nil
    self.receiving = false
    if operation then
        Callbacks.cancel(operation.worker)
    end
    -- Release all ownership before notifications or request settlement callbacks.
    local pending = self.requests
    self.requests = {}
    self.requestCount = 0
    table.clear(self.routeRequests)
    table.clear(self.batchListeners)
    table.clear(self.listeners)
    table.clear(self.cancelListeners)
    table.clear(self.receiveQueue)
    self.receiveQueueHead = 1
    self.receiveQueueTail = 0
    self.receiveQueueBytes = 0
    self.queuedUnreliableFrames = 0
    self.queuedUnreliableBytes = 0
    if self.egress then
        self.egress:close()
    end
    metric(self, "retained", 0, 0)
    if self.onTerminate then
        Callbacks.synchronous(self.onTerminate, reason)
    end
    for _, request in pending do
        if request then
            metric(self, "request", "cancelled")
            Callbacks.synchronous(request.callback, false, nil, reason)
        end
    end

    if operation then
        operation.complete(false, reason)
    end
end

function Impl._sendNow(
    self: PeerState,
    route: any,
    lane: string,
    payload: buffer,
    requestId: number?,
    batch: boolean?,
    latest: boolean?,
    compactBatch: boolean?,
    canSend: (() -> boolean)?
): (boolean, string?)
    if self.destroyed or not isBuffer(payload) then
        return false, if self.destroyed then "destroyed" else "payload_must_be_buffer"
    end
    if canSend ~= nil and type(canSend) ~= "function" then
        return false, "invalid_send_guard"
    end

    if buffer.len(payload) > route.maximumExpandedBytes then
        return false, "payload_too_large"
    end
    if lane == "request" and buffer.len(payload) > route.maximumRequestBytes then
        return false, "request_too_large"
    end

    local pending = if lane == "request" and requestId then self.requests[requestId] else nil
    local outbound = payload
    local compressed = false
    local expanded = nil

    if
        self.permitOutboundCompression
        and route.allowOutboundCompression == true
        and lane ~= "unreliable"
        and lane ~= "request"
        and lane ~= "cancel"
    then
        metric(self, "compression", "attempted", buffer.len(payload), nil)
        local packed, used, expandedSize, compressionError = Compression.maybeCompress(
            payload,
            self.compressor,
            route.compressionPolicy or self.compressionPolicy
        )
        if packed then
            outbound, compressed, expanded = packed, used, expandedSize
            metric(
                self,
                "compression",
                if used then "win" else "fallback",
                buffer.len(payload),
                buffer.len(packed)
            )
        elseif compressionError then
            metric(self, "compression", "rejected", buffer.len(payload), nil)
            return false, compressionError
        end
    end

    if buffer.len(outbound) > route.maximumPayloadBytes then
        return false, "payload_too_large"
    end

    local unreliable = lane == "unreliable"
    local sequence = if lane == "bulk" then 1 else nextSequence(self, route.id)
    local frame, err = Frame.encode({
        lane = lane,
        route = route.id,
        epoch = self.epoch,
        sequence = sequence,
        payload = outbound,
        requestId = requestId,
        compressed = compressed,
        expandedSize = expanded,
        batch = batch == true,
        compactBatch = compactBatch == true,
        latest = latest == true,
    })
    if not frame then
        return false, err
    end

    if buffer.len(frame) > route.maximumFrameBytes then
        return false, "frame_too_large"
    end

    local sender = if unreliable then self.sendUnreliable else self.sendReliable

    if type(sender) ~= "function" then
        return false, "transport_unavailable"
    end

    local scheduled = lane == "bulk" or latest == true

    if scheduled then
        if not self.egress then
            return false, "egress_scheduler_required"
        end

        local emit = sender
        if lane == "bulk" then
            -- A withheld reliable message must never consume a wire sequence.
            local routeId = route.id
            local reliableSender = self.sendReliable
            emit = function(queuedFrame: buffer)
                local nextSent = nextSequence(self, routeId)
                Frame.writeSequence(queuedFrame, nextSent)
                self.sentRoutes[routeId] = nextSent
                self.sentR = nextSent
                reliableSender(queuedFrame)
            end
        end
        local accepted, scheduleReason = self.egress:submit(
            if latest == true then "latest" else "bulk",
            route.id,
            frame,
            emit,
            not unreliable,
            canSend
        )
        if not accepted then
            return false, scheduleReason
        end
        if lane == "bulk" then
            return true, "queued"
        end
    else
        if canSend then
            local called, allowed = Callbacks.synchronous(canSend)
            if not called or allowed ~= true then
                metric(self, "egress", "withheld", buffer.len(frame))
                return false, "send_withheld"
            end
        end
        if self.destroyed then
            return false, "destroyed"
        end
        if lane == "request" and requestId then
            local reason = self:_checkRequest(requestId, pending)
            if reason then
                return false, reason
            end
        end
        local ok = safe(sender, frame)

        if not ok then
            self:_terminate("transport_failed")
            return false, "transport_failed"
        end
    end

    if unreliable then
        self.sentU = sequence
    else
        self.sentR = sequence
    end
    self.sentRoutes[route.id] = sequence
    return true, if scheduled then "queued" else nil
end

function Impl._send(
    self: PeerState,
    route: any,
    lane: string,
    payload: buffer,
    requestId: number?,
    batch: boolean?,
    latest: boolean?,
    compactBatch: boolean?,
    canSend: (() -> boolean)?
): (boolean, string?)
    if self.sending then
        return false, "send_in_progress"
    end
    self.sending = true
    local called, sent, reason = safe(
        self._sendNow,
        self,
        route,
        lane,
        payload,
        requestId,
        batch,
        latest,
        compactBatch,
        canSend
    )
    self.sending = false
    if not called then
        self:_terminate("transport_failed")
        return false, "transport_failed"
    end

    return sent, reason
end

function Impl.send(
    self: PeerState,
    routeId: number,
    payload: buffer,
    latest: boolean?,
    canSend: (() -> boolean)?
): (boolean, string?)
    local route = self.routes[routeId]

    if not route or route.lane == "request" then
        return false, "invalid_route"
    end

    if latest == true and route.lane ~= "unreliable" then
        return false, "latest_requires_unreliable"
    end

    return self:_send(route, route.lane, payload, nil, false, latest, nil, canSend)
end

function Impl.sendBatch(
    self: PeerState,
    routeId: number,
    items: any,
    canSend: (() -> boolean)?
): (boolean, string?)
    local route = self.routes[routeId]

    if
        not route
        or route.allowBatch ~= true
        or (route.lane ~= "reliable" and route.lane ~= "bulk")
    then
        return false, "batch_forbidden"
    end

    local payload, err = Frame.encodeBatch(items, {
        maximumItems = route.maximumBatchItems,
        maximumItemBytes = route.maximumBatchItemBytes,
        maximumPayloadBytes = route.maximumExpandedBytes,
    })
    if not payload then
        return false, err
    end
    metric(self, "batch", #items)
    return self:_send(route, route.lane, payload, nil, true, false, nil, canSend)
end

function Impl.sendBatchValues(
    self: PeerState,
    routeId: number,
    codec: any,
    values: any,
    canSend: (() -> boolean)?
): (boolean, string?)
    local route = self.routes[routeId]

    if
        not route
        or route.allowBatch ~= true
        or (route.lane ~= "reliable" and route.lane ~= "bulk")
        or type(codec) ~= "table"
        or type(codec.encodeBatch) ~= "function"
    then
        return false, "batch_forbidden"
    end

    if route.schemaFingerprint ~= nil and route.schemaFingerprint ~= codec.fingerprint then
        return false, "schema_mismatch"
    end

    local called, payload, err = safe(codec.encodeBatch, codec, values, {
        maximumItems = route.maximumBatchItems,
        maximumItemBytes = route.maximumBatchItemBytes,
        maximumPayloadBytes = route.maximumExpandedBytes,
    })
    if not called then
        return false, "batch_encoding_failed"
    end

    if not payload then
        return false, err
    end
    metric(self, "batch", #values)
    return self:_send(route, route.lane, payload, nil, true, false, nil, canSend)
end

function Impl.sendCompactBatchValues(
    self: PeerState,
    routeId: number,
    codec: any,
    values: any,
    canSend: (() -> boolean)?
): (boolean, string?)
    local route = self.routes[routeId]

    if
        not route
        or route.allowBatch ~= true
        or route.allowCompactBatch ~= true
        or (route.lane ~= "reliable" and route.lane ~= "bulk")
        or type(codec) ~= "table"
        or type(codec.encodeCompactBatch) ~= "function"
    then
        return false, "batch_forbidden"
    end

    if route.schemaFingerprint ~= nil and route.schemaFingerprint ~= codec.fingerprint then
        return false, "schema_mismatch"
    end

    local called, payload, err = safe(codec.encodeCompactBatch, codec, values, {
        maximumItems = route.maximumBatchItems,
        maximumItemBytes = route.maximumBatchItemBytes,
        maximumPayloadBytes = route.maximumExpandedBytes,
    })
    if not called then
        return false, "batch_encoding_failed"
    end

    if not payload then
        return false, err
    end
    metric(self, "batch", #values)
    return self:_send(route, route.lane, payload, nil, true, false, true, canSend)
end

function Impl._nextRequest(self: PeerState): number?
    for _ = 1, self.maxRequests + 1 do
        self.nextRequest = if self.nextRequest >= U32 then 1 else self.nextRequest + 1
        if self.requests[self.nextRequest] == nil then
            return self.nextRequest
        end
    end

    return nil
end

local function canOpenRequest(self: PeerState, route: Route): boolean
    return not self.destroyed
        and self.requestCount < self.maxRequests
        and (self.routeRequests[route.id] or 0) < route.maximumOutstandingRequests
end

function Impl.request(
    self: PeerState,
    routeId: number,
    payload: buffer,
    timeout: number,
    callback: any
): (number?, string?)
    local route = self.routes[routeId]
    if
        not route
        or route.lane ~= "request"
        or not finite(timeout)
        or timeout <= 0
        or timeout > self.maxTimeout
        or type(callback) ~= "function"
        or not canOpenRequest(self, route)
    then
        metric(self, "denial", "request_capacity")
        return nil, "invalid_request"
    end

    local ok, now = safe(self.clock)

    if not ok or not finite(now) then
        return nil, "clock_failed"
    end
    -- An application clock may open another request or retire this peer.
    if not canOpenRequest(self, route) then
        metric(self, "denial", "request_capacity")
        return nil, "invalid_request"
    end
    local requestId = self:_nextRequest()

    if not requestId then
        metric(self, "denial", "request_capacity")
        return nil, "request_capacity"
    end
    local pending: PendingRequest = {
        route = routeId,
        deadline = now + timeout,
        callback = callback,
    }
    self.requests[requestId] = pending
    self.requestCount += 1
    self.routeRequests[routeId] = (self.routeRequests[routeId] or 0) + 1
    metric(self, "request", "opened")
    if self.requests[requestId] ~= pending then
        return nil, if self.destroyed then "destroyed" else "request_settled"
    end
    local sent, err = self:_send(route, "request", payload, requestId, false, false)

    if not sent then
        if self.requests[requestId] == pending then
            self:_finishRequest(requestId, "cancelled", false, nil, err)
        end

        return nil, err
    end

    return requestId, nil
end

function Impl.respond(
    self: PeerState,
    routeId: number,
    requestId: number,
    payload: buffer
): (boolean, string?)
    local route = self.routes[routeId]

    if not route or route.lane ~= "request" then
        return false, "invalid_request"
    end

    return self:_send(route, "response", payload, requestId, false, false)
end

function Impl.cancel(self: PeerState, routeId: number, requestId: number): (boolean, string?)
    local route = self.routes[routeId]

    if not route or route.lane ~= "request" then
        return false, "invalid_request"
    end

    local sent, err = self:_send(route, "cancel", buffer.create(0), requestId, false, false)
    local pending = self.requests[requestId]

    if sent and pending and pending.route == routeId then
        self:_finishRequest(requestId, "cancelled", false, nil, "cancelled")
    end

    return sent, err
end

function Impl._expected(
    self: PeerState,
    route: number,
    lane: string,
    sequence: number
): (boolean, string?)
    local current = self.recvRoutes[route] or 0

    if current == 0 then
        if lane == "unreliable" or sequence == 1 then
            return true, nil
        end

        return false, "sequence_gap"
    end

    -- Zero is reserved. The nearer half of the sequence ring is forward.
    local distance = (sequence - current) % U32
    local forward = distance > 0 and distance <= SEQUENCE_HALF_RANGE

    if lane == "unreliable" then
        if not forward then
            return false, "stale_unreliable"
        end

        return true, nil
    end

    if distance ~= 1 then
        return false, if forward then "sequence_gap" else "replay"
    end

    return true, nil
end

function Impl._commit(self: PeerState, route: number, lane: string, sequence: number)
    self.recvRoutes[route] = sequence
    if lane == "unreliable" then
        self.recvU = sequence
    else
        self.recvR = sequence
    end
end

function Impl._receiveNow(self: PeerState, frame: buffer, carrier: string?): (boolean, string?)
    if self.destroyed or not isBuffer(frame) then
        return false, if self.destroyed then "destroyed" else "frame_must_be_buffer"
    end

    local raw = buffer.len(frame)

    if raw > self.maximumInboundFrameBytes then
        return false, "frame_too_large"
    end

    local meta, err = Frame.inspect(frame)
    if not meta then
        return false, err
    end

    if
        (carrier == "unreliable" and not laneIs(meta.lane, "unreliable"))
        or (carrier == "reliable" and laneIs(meta.lane, "unreliable"))
    then
        metric(self, "compatibilityMismatch")
        return false, "carrier_mismatch"
    end

    local route = self.routes[meta.route]

    if not route then
        metric(self, "compatibilityMismatch")
        return false, "unknown_route"
    end

    if meta.epoch ~= self.epoch then
        metric(self, "compatibilityMismatch")
        return false, "epoch_mismatch"
    end

    local laneOk = route.lane == meta.lane
        or (
            laneIs(route.lane, "request")
            and (laneIs(meta.lane, "response") or laneIs(meta.lane, "cancel"))
        )
    if not laneOk then
        metric(self, "compatibilityMismatch")
        return false, "lane_mismatch"
    end

    local expected, sequenceError = self:_expected(meta.route, meta.lane, meta.sequence)

    if not expected then
        return false, sequenceError
    end

    -- Consume valid sequences even when admission fails, so later frames stay in order.
    self:_commit(meta.route, meta.lane, meta.sequence)
    if
        raw > route.maximumFrameBytes
        or meta.payloadLength > route.maximumPayloadBytes
        or meta.expandedSize > route.maximumExpandedBytes
        or (meta.lane == "request" and meta.payloadLength > route.maximumRequestBytes)
    then
        return false, "route_bounds"
    end

    local responseId = if laneIs(meta.lane, "response") then meta.requestId else nil
    local responseRequest = if responseId then self.requests[responseId] else nil
    if responseRequest and responseRequest.route ~= meta.route then
        responseRequest = nil
    end
    if self.admit then
        local called, admitted, reason = safe(self.admit, meta.route, raw, meta.expandedSize)

        if self.destroyed then
            return false, "destroyed"
        end

        if not called or admitted ~= true then
            metric(self, "denial", if called then reason or "other" else "other")
            return false, if called then reason or "limited" else "admission_failed"
        end
    end

    if meta.compressed and route.allowOutboundCompression ~= true then
        return false, "compression_forbidden"
    end

    if meta.batch and route.allowBatch ~= true then
        return false, "batch_forbidden"
    end

    if meta.compactBatch and route.allowCompactBatch ~= true then
        return false, "compact_batch_forbidden"
    end

    local batchListener = if meta.batch then self.batchListeners[meta.route] else nil

    if meta.compactBatch and not batchListener then
        return false, "compact_batch_listener_required"
    end

    if responseId then
        local reason = responseBlockReason(self, responseId, responseRequest)
        if reason then
            return reason == "late_response", reason
        end
    end

    local directBatch = batchListener ~= nil and not meta.compressed
    local payload = if directBatch then nil else Frame.materialize(frame, meta)

    if meta.compressed then
        local output, compressionError = Compression.decompress(
            payload :: buffer,
            meta.expandedSize,
            self.compressor,
            route.maximumExpandedBytes
        )
        if not output then
            metric(self, "compression", "rejected", buffer.len(payload :: buffer), nil)
            return false, compressionError
        end
        payload = output
    end

    local slices = nil
    local batchValues = nil

    if meta.batch then
        if batchListener then
            local decoder = if meta.compactBatch
                then batchListener.codec.decodeCompactBatch
                else batchListener.codec.decodeBatch
            if type(decoder) ~= "function" then
                return false, "compact_batch_decoder_required"
            end

            local called, decoded, values, decodeError = safe(
                decoder,
                batchListener.codec,
                if directBatch then frame else payload,
                {
                    maximumItems = route.maximumBatchItems,
                    maximumItemBytes = route.maximumBatchItemBytes,
                    maximumPayloadBytes = route.maximumExpandedBytes,
                },
                if directBatch
                    then { offset = meta.payloadOffset, length = meta.payloadLength }
                    else nil
            )
            if not called or decoded ~= true then
                return false,
                    if called then decodeError or "invalid_batch" else "batch_decode_failed"
            end
            batchValues = values
        else
            slices, err = Frame.decodeBatch(payload, {
                maximumItems = route.maximumBatchItems,
                maximumItemBytes = route.maximumBatchItemBytes,
                maximumPayloadBytes = route.maximumExpandedBytes,
            })
            if not slices then
                return false, err
            end
        end
    end

    if self.destroyed then
        return false, "destroyed"
    end

    if responseId then
        local reason = responseBlockReason(self, responseId, responseRequest)
        if reason then
            return reason == "late_response", reason
        end
        self:_finishRequest(responseId, "completed", true, payload, nil)
        return true, nil
    end
    if laneIs(meta.lane, "cancel") then
        local cancelListener = self.cancelListeners[meta.route]

        if cancelListener then
            local ok = safe(cancelListener.callback, meta.requestId, {
                route = meta.route,
                epoch = meta.epoch,
                sequence = meta.sequence,
            })
            if not ok then
                return false, "listener_failed"
            end
        end

        return true, nil
    end

    -- A decoder can yield while its binding is replaced. Only its original
    -- registration can interpret and deliver these decoded values.
    if batchListener and self.batchListeners[meta.route] ~= batchListener then
        return true, "no_listener"
    end
    local listener = if batchListener then batchListener else self.listeners[meta.route]

    if not listener then
        return true, "no_listener"
    end

    local ok = safe(listener.callback, if batchListener then batchValues else payload, {
        route = meta.route,
        lane = meta.lane,
        epoch = meta.epoch,
        sequence = meta.sequence,
        requestId = meta.requestId,
        batch = meta.batch,
        compactBatch = meta.compactBatch,
        latest = meta.latest,
        slices = slices,
    })
    if ok then
        return true, nil
    end

    return false, "listener_failed"
end

function Impl._admitAttempt(self: PeerState, carrier: string?, frame: any): (boolean, string?)
    local ok, now = safe(self.clock)

    if not ok or not finite(now) then
        return false, "clock_failed"
    end

    local last = self.ingressPacketLast or now
    self.ingressPacketTokens = math.min(
        self.ingressPacketCapacity,
        self.ingressPacketTokens + math.max(0, now - last) * self.ingressPacketRefill
    )
    self.ingressPacketLast = math.max(last, now)
    local reserve = if carrier == "unreliable" then self.ingressReliableReserve else 0

    if self.ingressPacketTokens < 1 + reserve then
        return false, "ingress_packets"
    end
    self.ingressPacketTokens -= 1
    local attempt = self.attempt
    if attempt then
        if self.attempting then
            return false, "attempt_admission_failed"
        end
        self.attempting = true
        local raw = if isBuffer(frame) then buffer.len(frame) else 0
        local lane = if carrier == "unreliable" then "unreliable" else "reliable"
        local called, allowed, reason = Callbacks.synchronous(attempt, raw, lane)
        self.attempting = false
        if self.destroyed then
            return false, "destroyed"
        end
        if not called or type(allowed) ~= "boolean" then
            return false, "attempt_admission_failed"
        end
        if not allowed then
            return false, if type(reason) == "string" then reason else "limited"
        end
    end
    return true, nil
end

function Impl.receive(self: PeerState, frame: any, carrier: string?): (boolean, string?)
    if self.destroyed then
        return false, "destroyed"
    end

    local attempted, attemptReason = self:_admitAttempt(carrier, frame)

    if not attempted then
        if carrier ~= "unreliable" then
            self:_terminate(attemptReason or "ingress_limited")
        end
        metric(self, "denial", attemptReason or "ingress_packets")
        return false, attemptReason
    end

    if not isBuffer(frame) then
        return false, "frame_must_be_buffer"
    end

    local raw = buffer.len(frame)

    if raw > self.maximumInboundFrameBytes then
        return false, "frame_too_large"
    end

    local mustQueue = self.receiving or queuedFrames(self) > 0 or self.receiveRemaining <= 0

    if not mustQueue and self.acquireReceiveWork and not self.acquireReceiveWork() then
        mustQueue = true
    end

    if mustQueue then
        if
            carrier == "unreliable"
            and (
                self.queuedUnreliableFrames
                    >= self.maximumQueuedFrames - self.reserveQueueFrames
                or raw
                    > self.maximumQueuedBytes - self.reserveQueueBytes - self.queuedUnreliableBytes
            )
        then
            return false, "receive_backpressure"
        end

        if
            queuedFrames(self) >= self.maximumQueuedFrames
            or raw > self.maximumQueuedBytes - self.receiveQueueBytes
        then
            if carrier ~= "unreliable" then
                self:_terminate("receive_backpressure")
            end

            return false, "receive_backpressure"
        end
        self.receiveQueueTail += 1
        self.receiveQueue[self.receiveQueueTail] = {
            frame = frame,
            carrier = carrier :: string?,
            raw = raw,
        }
        self.receiveQueueBytes += raw
        if carrier == "unreliable" then
            self.queuedUnreliableFrames += 1
            self.queuedUnreliableBytes += raw
        end
        metric(self, "retained", queuedFrames(self), self.requestCount)
        if self.receiving then
            return true, "queued"
        end

        return self:_runReceive(function()
            self:_drainReceiveQueue(self.maximumReceiveFramesPerStep)
            return true, "queued"
        end)
    end

    return self:_runReceive(function()
        self.receiveRemaining -= 1
        local called, accepted, reason = safe(self._receiveNow, self, frame, carrier)
        local firstAccepted = if called then accepted else false
        local firstReason = if called then reason else "receive_failed"
        if self.receiveQueueHead <= self.receiveQueueTail then
            self:_drainReceiveQueue(self.maximumReceiveFramesPerStep - 1)
        end
        if not called then
            self:_terminate("receive_failed")
        end

        return firstAccepted, firstReason
    end)
end

function Impl._step(self: PeerState, drainEgress: boolean): number
    local operation = self.receiveOperation

    if operation and coroutine.status(operation.waiter) == "dead" then
        self:_terminate("receive_caller_cancelled")
    end

    if self.destroyed then
        return 0
    end
    -- A yielding listener owns the current slice; reentrant steps cannot refill it.
    if not self.receiving then
        self.receiveRemaining = self.maximumReceiveFramesPerStep
    end

    if self.egress and drainEgress then
        self.egress:step()
    end

    if self.destroyed then
        return 0
    end

    if not self.receiving and queuedFrames(self) > 0 then
        self:_runReceive(function()
            self:_drainReceiveQueue(self.maximumReceiveFramesPerStep)
            return true, "queued"
        end)
    end

    if self.destroyed or self.requestCount == 0 then
        return 0
    end

    local ok, now = safe(self.clock)

    if not ok or not finite(now) then
        return 0
    end

    local expired = {}

    for requestId, pending in self.requests do
        if pending and pending.deadline <= now then
            table.insert(expired, requestId)
        end
    end
    for _, requestId in ipairs(expired) do
        self:_finishRequest(requestId, "timeout", false, nil, "timeout")
    end

    return #expired
end

function Impl.step(self: PeerState): number
    return self:_step(true)
end

function Impl.destroy(self: PeerState)
    self:_terminate("destroyed")
end

function Impl.status(self: PeerState): any
    local egress = if self.egress then self.egress:status() else { items = 0, bytes = 0 }
    return {
        egressItems = egress.items,
        egressBytes = egress.bytes,
        destroyed = self.destroyed,
        terminalReason = self.terminalReason,
        receiveRemaining = self.receiveRemaining,
        outstandingRequests = self.requestCount,
        sentReliableSequence = self.sentR,
        sentUnreliableSequence = self.sentU,
        receivedReliableSequence = self.recvR,
        receivedUnreliableSequence = self.recvU,
        queuedFrames = queuedFrames(self),
        queuedBytes = self.receiveQueueBytes,
        queuedUnreliableFrames = self.queuedUnreliableFrames,
        queuedUnreliableBytes = self.queuedUnreliableBytes,
    }
end

return Peer
