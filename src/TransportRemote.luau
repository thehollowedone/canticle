--!strict

local Peer = if script then require(script.Parent.TransportPeer) else require("./TransportPeer")
type PeerState = typeof(Peer.new({}))
local Manifest = if script
    then require(script.Parent.TransportManifest)
    else require("./TransportManifest")
local Callbacks = if script
    then require(script.Parent.TransportCallbacks)
    else require("./TransportCallbacks")
local Remote = {}
local U32 = 4294967295

local function integer(value: any, minimum: number, maximum: number): boolean
    return type(value) == "number"
        and value == value
        and value ~= math.huge
        and value ~= -math.huge
        and value == math.floor(value)
        and value >= minimum
        and value <= maximum
end

local function defaultHeartbeat(): any
    if script then
        return game:GetService("RunService").Heartbeat
    end

    return nil
end

local function connect(signal: any, callback: any): any
    if signal == nil then
        return nil
    end

    local ok, connection = pcall(function()
        return signal:Connect(callback)
    end)
    return if ok then connection else nil
end

local function disconnect(connection: any)
    if connection then
        pcall(connection.Disconnect, connection)
    end
end

local function checkedManifest(routes: any, supplied: any): any
    local built, err = Manifest.build(routes)
    assert(built, err)
    assert(
        Manifest.matches(built, supplied and supplied.version, supplied and supplied.fingerprint),
        "transport manifest does not match routes"
    )
    return built
end

local function observe(metrics: any, counters: any?, event: string)
    if counters then
        counters[event] += 1
    end

    local callback = metrics and metrics.adapter

    if type(callback) == "function" then
        Callbacks.synchronous(callback, metrics, event)
    end
end

function Remote.client(
    reliable: RemoteEvent,
    unreliable: UnreliableRemoteEvent?,
    options: any
): (any, () -> ())
    assert(type(options) == "table", "peer options required")
    local handshake = options.handshakeRemote
    assert(handshake ~= nil, "transport handshake remote required")
    local manifest = checkedManifest(options.routes, options.manifest)
    local challenge = options.handshakeChallenge or math.random(1, 2147483647)
    assert(integer(challenge, 1, U32), "transport handshake challenge must be a nonzero u32")
    local metrics = options.metrics
    local attempts = options.maximumHandshakeAttempts or 10
    assert(integer(attempts, 1, 100), "invalid handshake attempt limit")
    local stepSignal = options.stepSignal or defaultHeartbeat()
    local initializationOwner: thread? = coroutine.running()
    local epoch: number? = nil
    local confirmed = false
    local state = "OPEN"
    local peer: any = nil
    local handshakeConnection: any = nil
    local reliableConnection: any = nil
    local unreliableConnection: any = nil
    local stepConnection: any = nil
    local function close()
        if state ~= "OPEN" then
            return
        end
        state = "CLOSED"
        initializationOwner = nil
        disconnect(handshakeConnection)
        disconnect(reliableConnection)
        disconnect(unreliableConnection)
        disconnect(stepConnection)
        if peer then
            peer:destroy()
        end
    end
    -- The caller cannot return a disposer if initialization is cancelled.
    -- Reuse normal lifecycle stepping to release that abandoned ownership.
    stepConnection = connect(stepSignal, function()
        if state ~= "OPEN" then
            return
        end

        local owner = initializationOwner

        if owner and coroutine.status(owner) == "dead" then
            close()
        elseif peer then
            peer:step()
        end
    end)
    handshakeConnection = handshake.OnClientEvent:Connect(function(...)
        if state ~= "OPEN" then
            return
        end

        if select("#", ...) ~= 5 then
            observe(metrics, nil, "handshake_denied")
            return
        end

        local replyChallenge, replyEpoch, version, fingerprint, phase = ...

        if replyChallenge ~= challenge or not integer(replyEpoch, 1, U32) then
            observe(metrics, nil, "handshake_denied")
            return
        end

        if not Manifest.matches(manifest, version, fingerprint) then
            observe(metrics, nil, "handshake_mismatch")
            return
        end

        if phase == "offer" then
            if epoch == nil then
                epoch = replyEpoch
            elseif epoch ~= replyEpoch then
                observe(metrics, nil, "handshake_denied")
            end
        elseif phase == "closed" and epoch == replyEpoch then
            if peer then
                peer:_terminate("remote_closed")
            end
            close()
        elseif phase == "ready" and epoch == replyEpoch then
            confirmed = true
        else
            observe(metrics, nil, "handshake_denied")
        end
    end)
    local waitForRetry = options.handshakeWait
        or function()
            if script then
                task.wait(0.5)
            end
        end
    for _ = 1, attempts do
        if epoch ~= nil then
            break
        end
        pcall(handshake.FireServer, handshake, challenge, manifest.version, manifest.fingerprint)
        if epoch == nil then
            pcall(waitForRetry)
        end
    end

    if epoch == nil or state ~= "OPEN" then
        observe(metrics, nil, "handshake_denied")
        close()
        error("transport handshake failed")
    end

    local config = table.clone(options)
    config.epoch = epoch
    local suppliedTerminate = config.onTerminate
    config.onTerminate = function(reason)
        if state == "OPEN" then
            -- One terminal control message, never replay application frames.
            close()
            Callbacks.synchronous(
                handshake.FireServer,
                handshake,
                challenge,
                manifest.version,
                manifest.fingerprint,
                "closed"
            )
        end

        if type(suppliedTerminate) == "function" then
            Callbacks.synchronous(suppliedTerminate, reason)
        end
    end
    config.sendReliable = function(frame)
        if not confirmed then
            observe(metrics, nil, "pre_ready_frame_rejected")
            error("transport peer is not ready")
        end
        reliable:FireServer(frame)
    end

    if unreliable then
        config.sendUnreliable = function(frame)
            if not confirmed then
                observe(metrics, nil, "pre_ready_frame_rejected")
                error("transport peer is not ready")
            end
            unreliable:FireServer(frame)
        end
    end

    local made, result = pcall(Peer.new, config)

    if not made then
        observe(metrics, nil, "peer_creation_failed")
        close()
        error("transport peer creation failed: " .. tostring(result))
    end
    peer = result
    reliableConnection = reliable.OnClientEvent:Connect(function(frame)
        if state == "OPEN" and confirmed then
            peer:receive(frame, "reliable")
        elseif state == "OPEN" then
            observe(metrics, nil, "pre_ready_frame_rejected")
        end
    end)
    unreliableConnection = if unreliable
        then unreliable.OnClientEvent:Connect(function(frame)
            if state == "OPEN" and confirmed then
                peer:receive(frame, "unreliable")
            elseif state == "OPEN" then
                observe(metrics, nil, "pre_ready_frame_rejected")
            end
        end)
        else nil
    local bindPeer: ((PeerState) -> ())? = options.bindPeer

    if type(bindPeer) == "function" then
        local bound = pcall(bindPeer, peer)

        if not bound or peer:status().destroyed then
            observe(metrics, nil, "peer_creation_failed")
            close()
            error("transport client peer binding failed")
        end
    end
    for _ = 1, attempts do
        if confirmed then
            break
        end
        pcall(
            handshake.FireServer,
            handshake,
            challenge,
            manifest.version,
            manifest.fingerprint,
            "ready"
        )
        if not confirmed then
            pcall(waitForRetry)
        end
    end
    -- Keep the bounded control listener for terminal notifications.
    if not confirmed or state ~= "OPEN" then
        observe(metrics, nil, "handshake_denied")
        close()
        error("transport handshake confirmation failed")
    end
    initializationOwner = nil
    return peer, close
end

return Remote
