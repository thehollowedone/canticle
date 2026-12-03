local Transport = require("../src/Transport")
local ServerTransport = require("../server/ServerTransport")

local function bytes(text)
    local out = buffer.create(#text)
    buffer.writestring(out, 0, text)
    return out
end

local function testAttemptAdmission()
    local calls, seen = 0, {}
    local function create(attempt, limit)
        return Transport.Peer.new({
            epoch = 7,
            routes = {
                { id = 1, lane = "reliable", maximumFrameBytes = 128, maximumPayloadBytes = 64 },
            },
            clock = function()
                return 0
            end,
            ingressPackets = { capacity = limit or 8, refillPerSecond = 0 },
            ingressReliableReserve = 0,
            sendReliable = function() end,
            attempt = attempt,
        })
    end
    local function frame(sequence)
        return assert(Transport.Frame.encode({
            lane = "reliable",
            route = 1,
            epoch = 7,
            sequence = sequence,
            payload = bytes("abc"),
        }))
    end
    local first = frame(1)
    local peer = create(function(raw, carrier)
        calls += 1
        table.insert(seen, { raw, carrier })
        if carrier == "unreliable" then
            return false, "attempt_peer_raw_bytes"
        end
        return true
    end, 4)
    local delivered = {}
    peer:on(1, function(_, meta)
        table.insert(delivered, meta.sequence)
    end)
    local allowed, reason = peer:receive(nil, "unreliable")
    assert(
        not allowed and reason == "attempt_peer_raw_bytes" and seen[1][1] == 0,
        "the attempt gate must receive zero bytes for a non-buffer"
    )
    allowed, reason = peer:receive(buffer.create(2048), "unreliable")
    assert(
        not allowed and reason == "attempt_peer_raw_bytes" and seen[2][1] == 2048,
        "the attempt gate must see the full oversized wire buffer"
    )
    assert(
        not peer:status().destroyed and peer:status().queuedFrames == 0,
        "denied unreliable attempts must leave the peer open and its queue empty"
    )
    assert(
        peer:receive(first) and peer:receive(frame(2), "reliable"),
        "both reliable frames must be accepted after the unreliable denials"
    )
    assert(
        seen[3][1] == buffer.len(first) and seen[3][2] == "reliable" and seen[1][2] == "unreliable",
        "the gate must see the complete frame length and the normalized physical carrier"
    )
    assert(
        #delivered == 2 and delivered[1] == 1 and delivered[2] == 2,
        "reliable listeners must observe both sequences exactly once in order"
    )
    allowed, reason = peer:receive(frame(3))
    assert(
        not allowed and reason == "ingress_packets" and calls == 4,
        "local packet budget runs first"
    )

    for _, case in
        {
            {
                function()
                    return false, "attempt_global_packets"
                end,
                "attempt_global_packets",
            },
            {
                function()
                    return false
                end,
                "limited",
            },
            {
                function()
                    return "yes"
                end,
                "attempt_admission_failed",
            },
            {
                function()
                    error("gate failure")
                end,
                "attempt_admission_failed",
            },
        }
    do
        local denied = create(case[1])
        allowed, reason = denied:receive(first)
        local status = denied:status()
        assert(
            not allowed and reason == case[2] and status.terminalReason == case[2],
            "a denied reliable attempt must report the terminal reason " .. case[2]
        )
        assert(
            status.receivedReliableSequence == 0 and status.queuedFrames == 0,
            "a denied reliable frame must neither advance the cursor nor enter the receive queue"
        )
    end
    local suspended
    local yielding = create(function()
        suspended = coroutine.running()
        coroutine.yield()
        return true
    end)
    allowed, reason = yielding:receive(first, "unreliable")
    assert(
        not allowed
            and reason == "attempt_admission_failed"
            and coroutine.status(suspended) == "dead",
        "a yielding attempt must be rejected and its suspended callback released"
    )
    assert(
        not yielding:status().destroyed,
        "a yielding gate on an unreliable frame must leave the peer open"
    )
    yielding:destroy()

    local reentrant
    reentrant = create(function()
        local nested, why = reentrant:receive(first)
        assert(
            not nested and why == "attempt_admission_failed",
            "a recursive reliable receive must fail the active attempt gate"
        )
        return true
    end)
    allowed, reason = reentrant:receive(first)
    assert(
        not allowed and reason == "destroyed" and reentrant:status().receivedReliableSequence == 0,
        "closing the peer during a nested receive must abandon the outer reliable frame"
    )
    assert(not pcall(create, "typo"), "invalid configuration must not silently disable admission")
    local plain = create(nil)
    allowed, reason = plain:receive(nil, "unreliable")
    assert(
        not allowed and reason == "frame_must_be_buffer" and plain:receive(first),
        "an unconfigured peer must retain normal frame validation and accept its next valid frame"
    )
    plain:destroy()
end

local function testRequestAdmissionCallbacks()
    local empty = buffer.create(0)
    -- Replaying seed 49173 minimized to arming a nested request and opening the outer one.
    for _, limits in
        {
            { peer = 1, route = 2, innerRoute = 2, expected = 1 },
            { peer = 2, route = 1, innerRoute = 1, expected = 1 },
            { peer = 2, route = 2, innerRoute = 1, expected = 2 },
        }
    do
        local peer, innerId
        local sent, settlements = 0, 0
        local armed = true
        local function settled()
            settlements += 1
        end
        peer = Transport.Peer.new({
            epoch = 1,
            maximumOutstandingRequests = limits.peer,
            routes = {
                { id = 1, lane = "request", maximumOutstandingRequests = limits.route },
                { id = 2, lane = "request", maximumOutstandingRequests = limits.route },
            },
            clock = function()
                if armed then
                    armed = false
                    innerId = peer:request(limits.innerRoute, empty, 1, settled)
                end
                return 0
            end,
            sendReliable = function()
                sent += 1
            end,
        })
        local outerId, reason = peer:request(1, empty, 1, settled)
        assert(innerId ~= nil, "the nested request owns the first available slot")
        assert(
            peer:status().outstandingRequests == limits.expected and sent == limits.expected,
            "a clock callback may consume the last peer or route request slot"
        )
        if limits.expected == 1 then
            assert(outerId == nil and reason == "invalid_request", "the outer open must be refused")
        else
            assert(
                outerId ~= nil and outerId ~= innerId,
                "two available slots admit distinct requests"
            )
        end
        peer:destroy()
        assert(settlements == limits.expected, "only admitted requests receive settlement")
    end

    local peer
    local now, sent, settled = 0, 0, 0
    peer = Transport.Peer.new({
        epoch = 1,
        routes = { { id = 1, lane = "request" } },
        clock = function()
            return now
        end,
        sendReliable = function()
            sent += 1
        end,
        metrics = {
            request = function(_, event)
                if event == "opened" then
                    now += 1
                    peer:step()
                end
            end,
        },
    })
    local requestId, reason = peer:request(1, empty, 1, function(ok, _, failure)
        assert(not ok and failure == "timeout", "the expired request must settle as a timeout")
        settled += 1
    end)
    assert(sent == 0, "a request settled before handoff must never reach the carrier")
    assert(
        requestId == nil and reason == "request_settled",
        "the caller must see the unsent request"
    )
    peer:destroy()
    assert(settled == 1, "retirement must not settle the request again")
end

local function testListenerReplacement()
    local receiver = Transport.Peer.new({
        epoch = 1,
        routes = { { id = 1, lane = "reliable" }, { id = 2, lane = "request" } },
        sendReliable = function() end,
    })
    local sender = Transport.Peer.new({
        epoch = 1,
        routes = { { id = 1, lane = "reliable" }, { id = 2, lane = "request" } },
        sendReliable = function(frame)
            assert(receiver:receive(frame, "reliable"), "the control frame must be received")
        end,
    })
    for _, method in { "on", "onCancel" } do
        local route = if method == "on" then 1 else 2
        local calls = 0
        local function listener()
            calls += 1
        end
        local function deliver()
            if method == "on" then
                assert(sender:send(route, bytes("data")), "the control event must send")
            else
                assert(sender:cancel(route, 1), "the control cancellation must send")
            end
        end
        local old = receiver[method](receiver, route, listener)
        local current = receiver[method](receiver, route, listener)
        old()
        old()
        deliver()
        assert(calls == 1, method .. " must preserve a newer binding of the same callback")
        current()
        deliver()
        assert(calls == 1, method .. " must stop delivery after the current owner disconnects")
    end
    sender:destroy()
    receiver:destroy()
end

local function testBatchDecodeOwnership()
    local codec = assert(Transport.Codec.compile({ type = "integer", min = 0, max = 255 }))
    for _, compact in { false, true } do
        local decode = if compact then "decodeCompactBatch" else "decodeBatch"
        local encode = if compact then "encodeCompactBatch" else "encodeBatch"
        for schedule = 0, 15 do
            local peer = Transport.Peer.new({
                epoch = 1,
                routes = {
                    {
                        id = 1,
                        lane = "reliable",
                        allowBatch = true,
                        allowCompactBatch = true,
                        schemaFingerprint = codec.fingerprint,
                    },
                },
                sendReliable = function() end,
            })
            local suspended
            local blocking = table.clone(codec)
            blocking[decode] = function(_, ...)
                suspended = coroutine.running()
                coroutine.yield()
                return codec[decode](codec, ...)
            end
            local calls = { 0, 0 }
            local function first()
                calls[1] += 1
            end
            local function second()
                calls[2] += 1
            end
            local releaseOriginal = peer:onBatchValues(1, blocking, first)
            local function send(sequence)
                return peer:receive(assert(Transport.Frame.encode({
                    lane = "reliable",
                    route = 1,
                    epoch = 1,
                    sequence = sequence,
                    batch = true,
                    compactBatch = compact,
                    payload = assert(codec[encode](codec, { 7 })),
                })))
            end
            local accepted, reason
            local caller = coroutine.create(function()
                accepted, reason = send(1)
            end)
            assert(coroutine.resume(caller) and suspended)
            assert(coroutine.status(caller) == "suspended")
            local originalLive, owner = true, 1
            for shift = 0, 1 do
                local event = math.floor(schedule / 4 ^ shift) % 4
                if event == 1 then
                    releaseOriginal()
                    if originalLive then
                        owner = nil
                    end
                    originalLive = false
                elseif event >= 2 then
                    owner = event - 1
                    peer:onBatchValues(1, codec, if owner == 1 then first else second)
                    originalLive = false
                end
            end
            assert(coroutine.resume(caller))
            assert(coroutine.status(caller) == "dead" and accepted)
            assert(reason == (if originalLive then nil else "no_listener"), "retired batch binding")
            assert(
                calls[1] == (if originalLive then 1 else 0) and calls[2] == 0,
                "retired decoder delivered"
            )
            if originalLive or owner == nil then
                peer:onBatchValues(1, codec, first)
                owner = 1
            end
            local before = calls[owner]
            assert(send(2))
            assert(calls[owner] == before + 1 and peer:status().receivedReliableSequence == 2)
            peer:destroy()
        end
    end
end

local function testDeadlinesAtUse()
    local empty = buffer.create(0)
    for _, boundary in { "send", "arrival", "admission", "copy" } do
        for _, checkedTime in { 0.5, 1, 1.5 } do
            local now, sent, copies = 0, 0, 0
            local expired = checkedTime >= 1
            local phase = boundary
            local metrics = Transport.Metrics.new()
            local requestMetric = metrics.request
            metrics.request = function(self, event)
                requestMetric(self, event)
                if phase == "send" and event == "opened" then
                    now = checkedTime
                end
            end
            local peer = Transport.Peer.new({
                epoch = 18,
                routes = { { id = 1, lane = "request" } },
                clock = function()
                    return now
                end,
                sendReliable = function()
                    sent += 1
                end,
                admit = function()
                    if phase == "admission" then
                        now = checkedTime
                    end
                    return true
                end,
                metrics = metrics,
            })
            local outcomes = {}
            local function start()
                return peer:request(1, empty, 1, function(ok, _, reason)
                    table.insert(outcomes, if ok then "completed" else reason)
                end)
            end
            local function reply(id, sequence)
                return peer:receive(assert(Transport.Frame.encode({
                    epoch = 18,
                    route = 1,
                    lane = "response",
                    sequence = sequence,
                    requestId = id,
                    payload = empty,
                })))
            end
            local id, reason = start()
            local emitted = boundary ~= "send" or not expired
            assert(sent == (if emitted then 1 else 0), "emission after deadline at " .. boundary)
            local nextSequence = 1
            if emitted then
                assert(id)
                local materialize = Transport.Frame.materialize
                Transport.Frame.materialize = function(...)
                    copies += 1
                    if phase == "copy" then
                        now = checkedTime
                    end
                    return materialize(...)
                end
                if phase == "arrival" then
                    now = checkedTime
                end
                local called, accepted, outcome = pcall(reply, id, 1)
                Transport.Frame.materialize = materialize
                assert(
                    called and accepted and outcome == (if expired then "late_response" else nil),
                    boundary
                )
                assert(copies == (if expired and phase ~= "copy" then 0 else 1))
                nextSequence = 2
            else
                assert(id == nil and reason == "timeout")
            end
            assert(#outcomes == 1 and outcomes[1] == (if expired then "timeout" else "completed"))
            assert(peer:status().outstandingRequests == 0)
            phase = "recovery"
            assert(reply(assert(start()), nextSequence))
            assert(#outcomes == 2 and outcomes[2] == "completed")
            peer:destroy()
        end
    end
end

return function()
    testDeadlinesAtUse()
    testBatchDecodeOwnership()
    testAttemptAdmission()
    testListenerReplacement()
    testRequestAdmissionCallbacks()
    local now = 0
    local sent = {}
    local metrics = ServerTransport.Metrics.new()
    local peer = Transport.Peer.new({
        epoch = 11,
        routes = {
            {
                id = 1,
                lane = "request",
                maximumFrameBytes = 256,
                maximumPayloadBytes = 128,
                maximumOutstandingRequests = 1,
            },
        },
        maximumOutstandingRequests = 4,
        maximumRequestTimeout = 10,
        clock = function()
            return now
        end,
        metrics = metrics,
        sendReliable = function(frame)
            table.insert(sent, frame)
        end,
    })

    local cancelReason = nil
    local firstId = assert(
        peer:request(1, bytes("first"), 5, function(success, _, reason)
            assert(not success, "cancel callback must report failure")
            cancelReason = reason
        end),
        "first request must open"
    )
    local blocked, blockedReason = peer:request(1, bytes("blocked"), 5, function()
        error("capacity-rejected request callback must not run")
    end)
    assert(
        blocked == nil and blockedReason == "invalid_request",
        "capacity must reject another request"
    )
    assert(peer:status().outstandingRequests == 1, "first request must remain outstanding")
    assert(peer:cancel(1, firstId), "outstanding request must cancel")
    assert(cancelReason == "cancelled", "cancel callback reason must match")
    assert(peer:status().outstandingRequests == 0, "cancel must release request capacity")

    local timeoutReason = nil
    assert(
        peer:request(1, bytes("timeout"), 5, function(success, _, reason)
            assert(not success, "timeout callback must report failure")
            timeoutReason = reason
        end),
        "timeout request must open"
    )
    now = 6
    assert(peer:step() == 1, "step must expire one request")
    assert(timeoutReason == "timeout", "timeout callback reason must match")
    assert(peer:status().outstandingRequests == 0, "timeout must release request capacity")

    local destroyReason = nil
    assert(
        peer:request(1, bytes("destroy"), 5, function(success, _, reason)
            assert(not success, "destroy callback must report failure")
            destroyReason = reason
        end),
        "destroyed request must open"
    )
    peer:destroy()
    assert(destroyReason == "destroyed", "destroy callback reason must match")
    assert(peer:status().outstandingRequests == 0, "destroy must clear request capacity")

    local snapshot = metrics:snapshot()
    assert(snapshot.requests.opened == 3, "opened request metric must match")
    assert(snapshot.requests.cancelled == 2, "cancelled request metric must match")
    assert(snapshot.requests.timeout == 1, "timeout request metric must match")
    assert(snapshot.denials.request_capacity == 1, "capacity denial metric must match")
    assert(#sent == 4, "three requests plus one cancel must be emitted")

    local invalidClockPeer = Transport.Peer.new({
        epoch = 12,
        routes = {
            {
                id = 1,
                lane = "request",
                maximumFrameBytes = 256,
                maximumPayloadBytes = 128,
            },
        },
        clock = function()
            return math.huge
        end,
        sendReliable = function() end,
    })
    local invalidClockRequest, invalidClockReason = invalidClockPeer:request(
        1,
        bytes("clock"),
        1,
        function()
            error("invalid-clock request callback must not run")
        end
    )
    assert(
        invalidClockRequest == nil and invalidClockReason == "clock_failed",
        "non-finite clocks must not retain requests"
    )
    assert(
        invalidClockPeer:status().outstandingRequests == 0,
        "clock failure must leave request capacity untouched"
    )
    invalidClockPeer:destroy()

    now = 0
    local lateMetrics = ServerTransport.Metrics.new()
    local latePeer = Transport.Peer.new({
        epoch = 13,
        routes = {
            {
                id = 1,
                lane = "request",
                maximumFrameBytes = 256,
                maximumPayloadBytes = 128,
            },
        },
        clock = function()
            return now
        end,
        sendReliable = function() end,
        metrics = lateMetrics,
    })
    local outboundId = assert(
        latePeer:request(1, bytes("outbound"), 1, function() end),
        "outbound collision fixture must open"
    )
    local inboundCancel = assert(
        Transport.Frame.encode({
            lane = "cancel",
            route = 1,
            epoch = 13,
            sequence = 1,
            requestId = outboundId,
            payload = buffer.create(0),
        }),
        "inbound cancel fixture must encode"
    )
    assert(latePeer:receive(inboundCancel), "inbound cancel must be consumed")
    assert(
        latePeer:status().outstandingRequests == 1,
        "an inbound request ID collision must not cancel a local outbound request"
    )
    now = 2
    assert(latePeer:step() == 1, "colliding local request must still timeout normally")

    local lateResponse = assert(
        Transport.Frame.encode({
            lane = "response",
            route = 1,
            epoch = 13,
            sequence = 2,
            requestId = outboundId,
            payload = bytes("late"),
        }),
        "late response fixture must encode"
    )
    local originalMaterialize = Transport.Frame.materialize
    local materialized = 0
    Transport.Frame.materialize = function(...)
        materialized += 1
        return originalMaterialize(...)
    end

    local called, lateOk, lateReason = pcall(latePeer.receive, latePeer, lateResponse)
    Transport.Frame.materialize = originalMaterialize
    assert(called and materialized == 0, "late responses must not allocate a payload copy")
    assert(
        lateOk and lateReason == "late_response",
        "a response after timeout must consume its cursor as late, not reject"
    )
    assert(
        lateMetrics:snapshot().requests.late == 1,
        "one late response must increment the late metric exactly once"
    )
    local inboundObserved = false
    latePeer:on(1, function()
        inboundObserved = true
    end)
    local afterLate = assert(
        Transport.Frame.encode({
            lane = "request",
            route = 1,
            epoch = 13,
            sequence = 3,
            requestId = 99,
            payload = bytes("after"),
        }),
        "post-late response fixture must encode"
    )
    assert(
        latePeer:receive(afterLate) and inboundObserved,
        "a late response must consume its wire cursor without wedging later requests"
    )
    latePeer:destroy()

    local emitted = {}
    local sendPeer = Transport.Peer.new({
        epoch = 14,
        routes = {
            { id = 1, lane = "reliable", maximumFrameBytes = 256, maximumPayloadBytes = 128 },
        },
        sendReliable = function(frame)
            coroutine.yield("sending")
            table.insert(emitted, frame)
        end,
    })
    local sendThread = coroutine.create(function()
        return sendPeer:send(1, bytes("first"))
    end)
    local resumed, marker = coroutine.resume(sendThread)
    assert(resumed and marker == "sending", "first sender must reach its yielding adapter")
    local concurrentSend, concurrentReason = sendPeer:send(1, bytes("second"))
    assert(
        not concurrentSend and concurrentReason == "send_in_progress",
        "concurrent yielding send adapters must not emit duplicate sequences"
    )
    assert(coroutine.resume(sendThread), "first sender must resume")
    assert(
        #emitted == 1 and sendPeer:status().sentReliableSequence == 1,
        "serialized sender must commit exactly one frame"
    )
    sendPeer:destroy()

    local receiveOrder = {}
    local receivePeer = Transport.Peer.new({
        epoch = 15,
        routes = {
            { id = 1, lane = "reliable", maximumFrameBytes = 256, maximumPayloadBytes = 128 },
        },
        sendReliable = function() end,
    })
    receivePeer:on(1, function(payload)
        local value = buffer.readstring(payload, 0, buffer.len(payload))
        table.insert(receiveOrder, value)
        if value == "first" then
            local args = table.pack(coroutine.yield("receiving", nil, 7))
            assert(
                args.n == 3 and args[1] == "continue" and args[2] == nil and args[3] == 8,
                "the listener must receive every value sent back through the suspended caller"
            )
        end
    end)
    local firstReceive = assert(
        Transport.Frame.encode({
            lane = "reliable",
            route = 1,
            epoch = 15,
            sequence = 1,
            payload = bytes("first"),
        }),
        "first serialized receive must encode"
    )
    local secondReceive = assert(
        Transport.Frame.encode({
            lane = "reliable",
            route = 1,
            epoch = 15,
            sequence = 2,
            payload = bytes("second"),
        }),
        "second serialized receive must encode"
    )
    local receiveThread = coroutine.create(function()
        return receivePeer:receive(firstReceive)
    end)
    local waiting = table.pack(coroutine.resume(receiveThread))
    assert(
        waiting.n == 4
            and waiting[1]
            and waiting[2] == "receiving"
            and waiting[3] == nil
            and waiting[4] == 7,
        "receive must forward all values from a yielding listener"
    )
    local queued, queuedReason = receivePeer:receive(secondReceive)
    assert(queued and queuedReason == "queued", "concurrent receive must enter the bounded queue")
    local completed = table.pack(coroutine.resume(receiveThread, "continue", nil, 8))
    assert(
        completed.n == 3 and completed[1] and completed[2] == true and completed[3] == nil,
        "resumed receive must return success and a nil reason"
    )
    assert(
        receiveOrder[1] == "first" and receiveOrder[2] == "second",
        "yielding listeners must still execute in reliable sequence order"
    )
    assert(receivePeer:status().queuedFrames == 0, "serialized receive queue must drain")
    receivePeer:destroy()

    local runtimeCodec = assert(Transport.Codec.compile({ type = "integer", min = 0, max = 255 }))
    local suspendedCodec = table.clone(runtimeCodec)
    suspendedCodec.decodeCompactBatch = function(_, ...)
        coroutine.yield("decoding")
        return runtimeCodec:decodeCompactBatch(...)
    end

    local retiredCalls = 0
    local decodingPeer = Transport.Peer.new({
        epoch = 16,
        routes = {
            {
                id = 1,
                lane = "reliable",
                allowBatch = true,
                allowCompactBatch = true,
                schemaFingerprint = runtimeCodec.fingerprint,
            },
        },
        sendReliable = function() end,
    })
    decodingPeer:onBatchValues(1, suspendedCodec, function()
        retiredCalls += 1
    end)
    local decodingFrame = assert(Transport.Frame.encode({
        lane = "reliable",
        route = 1,
        epoch = 16,
        sequence = 1,
        batch = true,
        compactBatch = true,
        payload = assert(runtimeCodec:encodeCompactBatch({ 1 })),
    }))
    local decodingThread = coroutine.create(function()
        return decodingPeer:receive(decodingFrame)
    end)
    local started, decodingMarker = coroutine.resume(decodingThread)
    assert(started and decodingMarker == "decoding", "decoder must suspend inside receive")
    decodingPeer:destroy()
    assert(
        coroutine.status(decodingThread) == "dead" and retiredCalls == 0,
        "destroy must close a suspended decoder instead of retaining its frame"
    )
end
