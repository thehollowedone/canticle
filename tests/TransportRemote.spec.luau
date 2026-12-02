local fs = require("@lune/fs")

local SharedTransport = require("../src/Transport")
local Transport = require("../server/ServerTransport")

local function signal()
    local handlers = {}
    local value = {}
    function value:Connect(handler)
        table.insert(handlers, handler)
        local live = true
        return {
            Disconnect = function()
                if not live then
                    return
                end
                live = false
                local index = table.find(handlers, handler)

                if index then
                    table.remove(handlers, index)
                end
            end,
        }
    end
    function value:Fire(...)
        local snapshot = table.clone(handlers)

        for _, handler in ipairs(snapshot) do
            handler(...)
        end
    end
    function value:Count()
        return #handlers
    end

    return value
end

local function bytes(text)
    local out = buffer.create(#text)
    buffer.writestring(out, 0, text)
    return out
end

local function testQueuedViewerPermissions()
    local viewers = { { UserId = 1 }, { UserId = 2 } }
    local permitted = { [viewers[1]] = true, [viewers[2]] = true }
    local deliveries = { [viewers[1]] = {}, [viewers[2]] = {} }
    local reliable = { OnServerEvent = signal() }
    function reliable:FireClient(viewer, frame)
        local decoded = assert(Transport.Frame.decode(frame))
        table.insert(deliveries[viewer], { buffer.tostring(decoded.payload), decoded.sequence })
    end

    local handshake = { OnServerEvent = signal() }
    function handshake:FireClient() end
    local heartbeat = signal()
    local routes = { { id = 1, lane = "bulk", maximumFrameBytes = 256, maximumPayloadBytes = 128 } }
    local manifest = assert(Transport.Manifest.build(routes))
    local server = Transport.Remote.server(reliable, nil, function()
        return {
            routes = routes,
            egress = {},
            clock = function()
                return 0
            end,
        }
    end, { handshakeRemote = handshake, manifest = manifest, stepSignal = heartbeat })

    for _, viewer in viewers do
        local challenge = viewer.UserId
        handshake.OnServerEvent:Fire(viewer, challenge, manifest.version, manifest.fingerprint)
        handshake.OnServerEvent:Fire(
            viewer,
            challenge,
            manifest.version,
            manifest.fingerprint,
            "ready"
        )
        local peer = assert(server:findPeer(viewer))
        assert(peer:send(1, bytes("private"), nil, function()
            return permitted[viewer]
        end))
        assert(peer:send(1, bytes("public")))
    end
    permitted[viewers[1]] = false
    heartbeat:Fire()

    local revoked = deliveries[viewers[1]]
    local allowed = deliveries[viewers[2]]
    assert(
        #revoked == 1 and revoked[1][1] == "public" and revoked[1][2] == 1,
        "a connected viewer who lost access must receive only the public frame at sequence one"
    )
    assert(
        #allowed == 2
            and allowed[1][1] == "private"
            and allowed[1][2] == 1
            and allowed[2][1] == "public"
            and allowed[2][2] == 2,
        "the other viewer must receive both frames in order"
    )
    server:destroy()
end

local function testSharedEgress(itemCap, byteCap, framesPerTurn)
    local now, queuedReceives, timeouts = 0, 0, 0
    local heartbeat = signal()
    local reliable = { OnServerEvent = signal() }
    local handshake = { OnServerEvent = signal() }
    function handshake:FireClient() end
    local routes =
        { { id = 1, lane = "bulk" }, { id = 2, lane = "request" }, { id = 3, lane = "reliable" } }
    local manifest = assert(Transport.Manifest.build(routes))
    local sequences = {}
    local frames = 0
    function reliable:FireClient(player, frame)
        local meta = assert(Transport.Frame.inspect(frame))
        if meta.route == 1 then
            frames += 1
            sequences[player] += 1
            assert(
                meta.sequence == sequences[player],
                "queued reliable sequence must stay contiguous"
            )
        end
    end
    local server = Transport.Remote.server(reliable, nil, function()
        return {
            routes = routes,
            egress = { maximumAgeSeconds = 10 },
            maximumReceiveFramesPerStep = 1,
            clock = function()
                return now
            end,
        }
    end, {
        handshakeRemote = handshake,
        manifest = manifest,
        stepSignal = heartbeat,
        maximumEgressItemsPerStep = itemCap,
        maximumEgressBytesPerStep = byteCap,
    })
    local players = {}
    for i = 1, 6 do
        local player = { UserId = i }
        players[i] = player
        sequences[player] = 0
        handshake.OnServerEvent:Fire(player, i, manifest.version, manifest.fingerprint)
        handshake.OnServerEvent:Fire(player, i, manifest.version, manifest.fingerprint, "ready")
        local peer = assert(server:findPeer(player))
        if byteCap == 29 then
            local accepted, reason = peer:send(1, bytes("xx"))
            assert(
                not accepted and reason == "egress_capacity",
                "an item that cannot fit must reject at admission"
            )
        end
        for _ = 1, 4 do
            assert(peer:send(1, bytes("x")))
        end
        assert(peer:request(2, bytes("r"), 0.1, function(ok, _, reason)
            if not ok and reason == "timeout" then
                timeouts += 1
            end
        end))
        peer:on(3, function()
            queuedReceives += 1
        end)
        for seq = 1, 2 do
            reliable.OnServerEvent:Fire(
                player,
                assert(Transport.Frame.encode({
                    epoch = peer.epoch,
                    sequence = seq,
                    route = 3,
                    lane = "reliable",
                    payload = bytes("r"),
                }))
            )
        end
    end
    assert(queuedReceives == 6, "each peer must receive its first frame before the heartbeat")
    now = 1
    for step = 1, 24 / framesPerTurn do
        local before = frames
        heartbeat:Fire()
        assert(
            frames - before == framesPerTurn,
            `server scheduled {frames - before} frames, expected {framesPerTurn}`
        )
        if step == 1 then
            assert(
                queuedReceives == 12 and timeouts == 6,
                "send budgets must not block ingress or timeout settlement"
            )
            for _, player in players do
                server:findPeer(player):step()
            end
            assert(
                frames - before == framesPerTurn,
                "direct peer steps must share the adapter's budget"
            )
        end
        if step == 6 / framesPerTurn then
            for _, player in players do
                assert(sequences[player] == 1, "a waiting peer missed its turn")
            end
        end
    end
    for _, player in players do
        assert(sequences[player] == 4, "each peer must receive all four queued bulk frames")
    end
    server:destroy()
end

return function()
    local defaultProject = fs.readFile("default.project.json")
    local serverProject = fs.readFile("server.project.json")
    assert(
        defaultProject:find('"$path": "src"', 1, true)
            and not defaultProject:find('"$path": "server"', 1, true),
        "the default replicated model must exclude the server source tree"
    )
    assert(
        serverProject:find('"CanticleServer"', 1, true)
            and serverProject:find('"$path": "server"', 1, true),
        "the server model must package only the private server facade"
    )
    assert(SharedTransport.Admission == nil, "shared transport must not export server admission")
    assert(SharedTransport.Remote.server == nil, "shared transport remote must be client only")
    assert(Transport.Admission ~= nil, "server facade must export admission")
    assert(Transport.AttemptAdmission ~= nil, "server facade must export attempt admission")
    assert(Transport.Remote.server ~= nil, "server facade must export the server adapter")
    assert(
        Transport.Remote.client == SharedTransport.Remote.client,
        "server facade must reuse the unchanged client adapter"
    )
    testSharedEgress(2, 4096, 2)
    testSharedEgress(8, 29, 1)
    do
        local routes = { { id = 1, lane = "reliable" } }
        local manifest = assert(Transport.Manifest.build(routes))
        local player = { UserId = 1 }
        local handshake = { OnServerEvent = signal() }
        local offers = 0
        function handshake:FireClient()
            offers += 1
        end
        local now = 0
        local server = Transport.Remote.server({ OnServerEvent = signal() }, nil, function()
            return { routes = routes }
        end, {
            handshakeRemote = handshake,
            manifest = manifest,
            clock = function()
                return now
            end,
        })
        now = math.huge
        handshake.OnServerEvent:Fire(player, 1, manifest.version, manifest.fingerprint)
        assert(offers == 0, "a failed clock sample must not open a handshake window")
        now = 0
        handshake.OnServerEvent:Fire(player, 1, manifest.version, manifest.fingerprint)
        assert(offers == 1, "a valid clock must allow the next handshake")
        server:destroy()
    end
    testQueuedViewerPermissions()
    local player = { UserId = 77 }
    local reliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    function reliable:FireServer(frame)
        self.OnServerEvent:Fire(player, frame)
    end
    function reliable:FireClient(target, frame)
        assert(target == player, "server must target the owning peer")
        self.OnClientEvent:Fire(frame)
    end

    local unreliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    function unreliable:FireServer(frame)
        self.OnServerEvent:Fire(player, frame)
    end
    function unreliable:FireClient(target, frame)
        assert(target == player, "server must target the owning unreliable peer")
        self.OnClientEvent:Fire(frame)
    end

    local handshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    function handshake:FireServer(...)
        self.OnServerEvent:Fire(player, ...)
    end
    function handshake:FireClient(target, ...)
        assert(target == player, "handshake must target the owning peer")
        self.OnClientEvent:Fire(...)
    end

    local players = { PlayerRemoving = signal() }
    local heartbeat = signal()
    local now = 0
    local routes = {
        { id = 1, lane = "reliable", maximumFrameBytes = 256, maximumPayloadBytes = 128 },
        { id = 2, lane = "request", maximumFrameBytes = 256, maximumPayloadBytes = 128 },
        { id = 3, lane = "unreliable", maximumFrameBytes = 1000, maximumPayloadBytes = 900 },
    }
    local manifest = assert(Transport.Manifest.build(routes), "route manifest must build")
    local serverMetrics = Transport.Metrics.new()
    local observed = {}
    local server = Transport.Remote.server(reliable, unreliable, function()
        return {
            epoch = 91,
            routes = routes,
            clock = function()
                return now
            end,
        }
    end, {
        handshakeRemote = handshake,
        manifest = manifest,
        initialEpoch = 90,
        players = players,
        stepSignal = heartbeat,
        metrics = serverMetrics,
        onPeer = function(_, peer)
            peer:on(1, function(payload)
                table.insert(observed, buffer.readstring(payload, 0, buffer.len(payload)))
            end)
            peer:on(2, function() end)
        end,
    })
    local premature = assert(Transport.Frame.encode({
        lane = "reliable",
        route = 1,
        epoch = 91,
        sequence = 1,
        payload = bytes("premature"),
    }))
    reliable.OnServerEvent:Fire(player, premature)
    unreliable.OnServerEvent:Fire(player, premature)
    handshake.OnServerEvent:Fire(player)
    handshake.OnServerEvent:Fire(player, 122, manifest.version, manifest.fingerprint + 1)
    assert(
        server:findPeer(player) == nil and #observed == 0,
        "application frames and incompatible handshakes must not create a peer"
    )
    local initialAdapter = server:status().adapter
    assert(
        initialAdapter.pre_ready_frame_rejected == 2
            and initialAdapter.handshake_denied == 1
            and initialAdapter.handshake_mismatch == 1,
        "adapter status must distinguish pre-ready frames, denials, and manifest mismatches"
    )
    local initialMetrics = serverMetrics:snapshot().adapter
    assert(
        initialMetrics.pre_ready_frame_rejected == 2
            and initialMetrics.handshake_denied == 1
            and initialMetrics.handshake_mismatch == 1,
        "transport metrics must receive the same fixed adapter outcomes"
    )
    local clientMetrics = Transport.Metrics.new()
    local client, closeClient = Transport.Remote.client(reliable, unreliable, {
        routes = routes,
        manifest = manifest,
        handshakeRemote = handshake,
        handshakeChallenge = 123,
        metrics = clientMetrics,
        clock = function()
            return now
        end,
        stepSignal = heartbeat,
        bindPeer = function()
            reliable.OnClientEvent:Fire(premature)
        end,
    })
    assert(
        clientMetrics:snapshot().adapter.pre_ready_frame_rejected == 1,
        "the client must reject and count data delivered before final readiness"
    )

    assert(client:send(1, bytes("hello")), "client adapter must send")
    assert(observed[1] == "hello", "server onPeer must bind before first dispatch")
    assert(server:findPeer(player) ~= nil, "server handle must expose the created peer")

    local timedOut = false
    assert(
        client:request(2, bytes("wait"), 1, function(ok, _, reason)
            timedOut = not ok and reason == "timeout"
        end),
        "adapter request must open"
    )
    now = 2
    heartbeat:Fire()
    assert(timedOut, "adapter heartbeat must service request deadlines automatically")

    local wrongCarrier = assert(
        Transport.Frame.encode({
            lane = "reliable",
            route = 1,
            epoch = 91,
            sequence = 2,
            payload = bytes("carrier"),
        }),
        "carrier fixture must encode"
    )
    unreliable.OnServerEvent:Fire(player, wrongCarrier)
    assert(#observed == 1, "unreliable carrier must reject a declared reliable frame")
    reliable.OnServerEvent:Fire(player, wrongCarrier)
    assert(observed[2] == "carrier", "carrier mismatch must not burn the route sequence")

    handshake.OnServerEvent:Fire(player, 124, manifest.version, manifest.fingerprint)
    assert(
        server:status().adapter.session_replaced == 1,
        "a changed challenge must record one generation replacement"
    )

    players.PlayerRemoving:Fire(player)
    assert(server:findPeer(player) == nil, "player departure must destroy and release its peer")
    closeClient()
    server:destroy()
    assert(server:status().state == "CLOSED", "server adapter must complete lifecycle teardown")

    local budgetPlayer = { UserId = 88 }
    local budgetReliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    function budgetReliable:FireClient() end
    local budgetHandshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    function budgetHandshake:FireClient() end
    local budgetPlayers = { PlayerRemoving = signal() }
    local budgetPayload = bytes("adapter-owned-byte-admission")
    local budgetFirst = assert(Transport.Frame.encode({
        lane = "reliable",
        route = 1,
        epoch = 501,
        sequence = 1,
        payload = budgetPayload,
    }))
    local budgetSecond = assert(Transport.Frame.encode({
        lane = "reliable",
        route = 1,
        epoch = 501,
        sequence = 2,
        payload = budgetPayload,
    }))
    local budgetMetrics = Transport.Metrics.new()
    local budgetObserved = 0
    local customAdmissions = 0
    local budgetServer = Transport.Remote.server(budgetReliable, nil, function()
        return {
            routes = routes,
            metrics = budgetMetrics,
            admit = function()
                customAdmissions += 1
                return true
            end,
        }
    end, {
        handshakeRemote = budgetHandshake,
        manifest = manifest,
        initialEpoch = 500,
        players = budgetPlayers,
        stepSignal = false,
        admission = {
            clock = function()
                return 0
            end,
            rawBytes = { capacity = buffer.len(budgetFirst), refillPerSecond = 0 },
        },
        onPeer = function(_, peer)
            peer:on(1, function()
                budgetObserved += 1
            end)
        end,
    })
    budgetHandshake.OnServerEvent:Fire(budgetPlayer, 800, manifest.version, manifest.fingerprint)
    budgetHandshake.OnServerEvent:Fire(
        budgetPlayer,
        800,
        manifest.version,
        manifest.fingerprint,
        "ready"
    )
    budgetReliable.OnServerEvent:Fire(budgetPlayer, budgetFirst)
    budgetReliable.OnServerEvent:Fire(budgetPlayer, budgetSecond)
    assert(
        budgetObserved == 1
            and customAdmissions == 1
            and budgetMetrics:snapshot().denials.peer_raw_bytes == 1,
        "server adapters must enforce shared byte admission before caller admission and dispatch"
    )
    budgetPlayers.PlayerRemoving:Fire(budgetPlayer)
    local budgetRejoined = assert(Transport.Frame.encode({
        lane = "reliable",
        route = 1,
        epoch = 502,
        sequence = 1,
        payload = budgetPayload,
    }))
    budgetHandshake.OnServerEvent:Fire(budgetPlayer, 801, manifest.version, manifest.fingerprint)
    budgetHandshake.OnServerEvent:Fire(
        budgetPlayer,
        801,
        manifest.version,
        manifest.fingerprint,
        "ready"
    )
    budgetReliable.OnServerEvent:Fire(budgetPlayer, budgetRejoined)
    assert(
        budgetObserved == 2 and customAdmissions == 2,
        "player removal must release adapter-owned peer admission"
    )
    budgetServer:destroy()

    local failedReliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    function failedReliable:FireClient() end
    local failedHandshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    function failedHandshake:FireClient() end
    local failureMetrics = Transport.Metrics.new()
    local failedServer = Transport.Remote.server(failedReliable, nil, function()
        return nil
    end, {
        handshakeRemote = failedHandshake,
        manifest = manifest,
        initialEpoch = 300,
        stepSignal = false,
        players = false,
        metrics = failureMetrics,
    })
    failedHandshake.OnServerEvent:Fire(player, 700, manifest.version, manifest.fingerprint)
    failedHandshake.OnServerEvent:Fire(player, 700, manifest.version, manifest.fingerprint, "ready")
    assert(
        failedServer:status().adapter.peer_creation_failed == 1
            and failureMetrics:snapshot().adapter.peer_creation_failed == 1,
        "peer construction failures must remain visible without exposing their error"
    )
    failedServer:destroy()

    local mismatchReliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    local mismatchHandshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    function mismatchHandshake:FireServer(challenge, version, fingerprint)
        self.OnClientEvent:Fire(challenge, 401, version, fingerprint + 1, "offer")
    end

    local mismatchMetrics = Transport.Metrics.new()
    local mismatchCreated = pcall(Transport.Remote.client, mismatchReliable, nil, {
        routes = routes,
        manifest = manifest,
        handshakeRemote = mismatchHandshake,
        handshakeChallenge = 900,
        maximumHandshakeAttempts = 1,
        handshakeWait = function() end,
        stepSignal = false,
        metrics = mismatchMetrics,
    })
    local mismatchAdapter = mismatchMetrics:snapshot().adapter
    assert(
        not mismatchCreated
            and mismatchAdapter.handshake_mismatch == 1
            and mismatchAdapter.handshake_denied == 1,
        "client handshake mismatch and terminal denial must be separately observable"
    )

    local creationReliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    local creationHandshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    function creationHandshake:FireServer(challenge, version, fingerprint, phase)
        if phase == nil then
            self.OnClientEvent:Fire(challenge, 402, version, fingerprint, "offer")
            self.OnClientEvent:Fire(challenge, 402, version, fingerprint, "offer")
        end
    end

    local creationMetrics = Transport.Metrics.new()
    local clientCreated = pcall(Transport.Remote.client, creationReliable, nil, {
        routes = routes,
        manifest = manifest,
        handshakeRemote = creationHandshake,
        handshakeChallenge = 901,
        maximumHandshakeAttempts = 1,
        maximumOutstandingRequests = 0,
        handshakeWait = function() end,
        stepSignal = false,
        metrics = creationMetrics,
    })
    local creationAdapter = creationMetrics:snapshot().adapter
    assert(
        not clientCreated
            and creationAdapter.peer_creation_failed == 1
            and creationAdapter.handshake_denied == 0,
        "client creation failures must be bounded without misclassifying idempotent offers"
    )
    local boundedMetrics = Transport.Metrics.new()
    boundedMetrics:adapter("unrecognized")
    local boundedAdapter = boundedMetrics:snapshot().adapter
    assert(
        boundedAdapter.other == 1 and boundedAdapter.unrecognized == nil,
        "adapter metrics must collapse unknown labels into one fixed bucket"
    )

    for _, phase in { "offer", "binding", "ready" } do
        local abandonedReliable = { OnClientEvent = signal() }
        function abandonedReliable:FireServer() end
        local abandonedUnreliable = { OnClientEvent = signal() }
        function abandonedUnreliable:FireServer() end
        local abandonedHandshake = { OnClientEvent = signal() }
        function abandonedHandshake:FireServer(challenge, version, fingerprint, ready)
            if phase ~= "offer" and ready == nil then
                self.OnClientEvent:Fire(challenge, 999, version, fingerprint, "offer")
            end
        end

        local abandonedHeartbeat = signal()
        local boundPeer
        local initializing = coroutine.create(function()
            Transport.Remote.client(abandonedReliable, abandonedUnreliable, {
                routes = routes,
                manifest = manifest,
                handshakeRemote = abandonedHandshake,
                handshakeChallenge = 902,
                maximumHandshakeAttempts = 1,
                handshakeWait = function()
                    coroutine.yield()
                end,
                stepSignal = abandonedHeartbeat,
                bindPeer = function(peer)
                    boundPeer = peer
                    if phase == "binding" then
                        coroutine.yield()
                    end
                end,
            })
        end)
        assert(coroutine.resume(initializing), "client fixture must suspend during " .. phase)
        assert(
            coroutine.status(initializing) == "suspended",
            "initialization must remain in flight"
        )
        assert(coroutine.close(initializing), "caller cancellation fixture must close")
        abandonedHeartbeat:Fire()
        assert(
            abandonedHandshake.OnClientEvent:Count() == 0
                and abandonedReliable.OnClientEvent:Count() == 0
                and abandonedUnreliable.OnClientEvent:Count() == 0
                and abandonedHeartbeat:Count() == 0,
            "cancelled client initialization must release every adapter connection during " .. phase
        )
        assert(
            not boundPeer or boundPeer:status().destroyed,
            "cancelled binding must destroy its peer"
        )
        abandonedHeartbeat:Fire()
    end

    local completedReliable = { OnClientEvent = signal() }
    function completedReliable:FireServer() end
    local completedHandshake = { OnClientEvent = signal() }
    function completedHandshake:FireServer(challenge, version, fingerprint, phase)
        self.OnClientEvent:Fire(challenge, 1000, version, fingerprint, phase or "offer")
    end

    local completedHeartbeat = signal()
    local completedPeer, completedClose
    local completedOwner = coroutine.create(function()
        completedPeer, completedClose = Transport.Remote.client(completedReliable, nil, {
            routes = routes,
            manifest = manifest,
            handshakeRemote = completedHandshake,
            handshakeChallenge = 903,
            stepSignal = completedHeartbeat,
        })
    end)
    assert(coroutine.resume(completedOwner), "successful caller must return its peer")
    assert(coroutine.status(completedOwner) == "dead", "completed setup caller has finished")
    completedHeartbeat:Fire()
    assert(
        not completedPeer:status().destroyed and completedHeartbeat:Count() == 1,
        "a completed initialization transfers ownership instead of abandoning the live peer"
    )
    completedClose()
    assert(
        completedHeartbeat:Count() == 0 and completedReliable.OnClientEvent:Count() == 0,
        "completed client cleanup must release heartbeat and reliable event connections"
    )

    local invalidHandshake = { OnClientEvent = signal() }
    local invalidCreated = pcall(Transport.Remote.client, completedReliable, nil, {
        routes = routes,
        manifest = manifest,
        handshakeRemote = invalidHandshake,
        maximumHandshakeAttempts = 0,
        stepSignal = completedHeartbeat,
    })
    assert(
        not invalidCreated
            and invalidHandshake.OnClientEvent:Count() == 0
            and completedHeartbeat:Count() == 0,
        "invalid initialization options must fail before any lifecycle connection is attached"
    )

    local raceReliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    function raceReliable:FireClient() end
    local raceHandshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    function raceHandshake:FireClient() end
    local entered = false
    local raceServer = Transport.Remote.server(raceReliable, nil, function()
        entered = true
        coroutine.yield()
        return { routes = routes }
    end, {
        handshakeRemote = raceHandshake,
        manifest = manifest,
        initialEpoch = 200,
        stepSignal = false,
        players = false,
    })
    raceHandshake.OnServerEvent:Fire(player, 555, manifest.version, manifest.fingerprint)
    local setup = coroutine.create(function()
        raceHandshake.OnServerEvent:Fire(
            player,
            555,
            manifest.version,
            manifest.fingerprint,
            "ready"
        )
    end)
    assert(coroutine.resume(setup) and entered, "peer creation fixture must suspend in optionsFor")
    raceServer:destroy()
    assert(coroutine.resume(setup), "suspended peer creation must resume after teardown")
    assert(
        raceServer:findPeer(player) == nil and raceServer:status().state == "CLOSED",
        "teardown must invalidate a yielding peer creation"
    )

    local generationReliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    function generationReliable:FireClient() end
    local generationHandshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    local readyChallenges = {}
    function generationHandshake:FireClient(_, challenge, _, _, _, phase)
        if phase == "ready" then
            table.insert(readyChallenges, challenge)
        end
    end

    local generationPeers = {}
    local generationServer = Transport.Remote.server(generationReliable, nil, function()
        return { routes = routes }
    end, {
        handshakeRemote = generationHandshake,
        manifest = manifest,
        initialEpoch = 300,
        stepSignal = false,
        players = false,
        onPeer = function(_, peer)
            table.insert(generationPeers, peer)
            coroutine.yield()
        end,
    })
    local function beginGeneration(challenge)
        generationHandshake.OnServerEvent:Fire(
            player,
            challenge,
            manifest.version,
            manifest.fingerprint
        )
        local thread = coroutine.create(function()
            generationHandshake.OnServerEvent:Fire(
                player,
                challenge,
                manifest.version,
                manifest.fingerprint,
                "ready"
            )
        end)
        assert(coroutine.resume(thread), "generation binding must suspend successfully")
        return thread
    end

    local retiredBinding = beginGeneration(600)
    local currentBinding = beginGeneration(601)
    assert(#generationPeers == 2, "both generations must reach their own binding callback")
    assert(
        coroutine.resume(retiredBinding),
        "retired binding must finish without erasing ownership"
    )
    assert(
        generationServer:findPeer(player) == generationPeers[2]
            and generationPeers[1]:status().destroyed,
        "retired binding must preserve the replacement peer"
    )
    assert(coroutine.resume(currentBinding), "current binding must retain its creation token")
    assert(
        generationServer:findPeer(player) == generationPeers[2]
            and not generationPeers[2]:status().destroyed
            and #readyChallenges == 1
            and readyChallenges[1] == 601,
        "only the replacement generation must complete readiness"
    )
    assert(
        generationPeers[2]:send(1, bytes("replacement")),
        "replacement generation must remain usable after stale binding completes"
    )
    generationServer:destroy()

    local departureReliable = { OnClientEvent = signal(), OnServerEvent = signal() }
    function departureReliable:FireClient() end
    local departureHandshake = { OnClientEvent = signal(), OnServerEvent = signal() }
    local offers = {}
    local offerEpochs = {}
    function departureHandshake:FireClient(_, challenge, epoch, _, _, phase)
        if phase == "offer" then
            table.insert(offers, challenge)
            offerEpochs[challenge] = epoch
        end
    end

    local departureServer = Transport.Remote.server(departureReliable, nil, function()
        return { routes = routes }
    end, {
        handshakeRemote = departureHandshake,
        manifest = manifest,
        initialEpoch = 400,
        stepSignal = false,
        players = false,
    })
    departureHandshake.OnServerEvent:Fire(player, 700, manifest.version, manifest.fingerprint)
    departureHandshake.OnServerEvent:Fire(
        player,
        700,
        manifest.version,
        manifest.fingerprint,
        "ready"
    )
    local departingPeer = departureServer:findPeer(player)
    local departureEntered = false
    assert(
        departingPeer:request(2, bytes("pending"), 1, function()
            departureEntered = true
            coroutine.yield()
        end),
        "old generation must have a pending request cleanup callback"
    )
    local replacing = coroutine.create(function()
        departureHandshake.OnServerEvent:Fire(player, 701, manifest.version, manifest.fingerprint)
    end)
    assert(
        coroutine.resume(replacing) and departureEntered,
        "replacement must settle old callbacks without suspension"
    )
    departureHandshake.OnServerEvent:Fire(player, 702, manifest.version, manifest.fingerprint)
    departureHandshake.OnServerEvent:Fire(
        player,
        702,
        manifest.version,
        manifest.fingerprint,
        "ready"
    )
    local newestPeer = departureServer:findPeer(player)
    assert(
        coroutine.status(replacing) == "dead",
        "yielding settlement must not suspend replacement"
    )
    assert(#offers == 3 and offers[3] == 702, "each completed replacement must emit its own offer")
    assert(
        newestPeer
            and departureServer:findPeer(player) == newestPeer
            and newestPeer:send(1, bytes("still active")),
        "yielding old cleanup must not retire or replace the newest active session"
    )
    assert(
        newestPeer:request(2, bytes("epoch pending"), 1, function()
            coroutine.yield()
        end),
        "epoch fixture must attempt to yield during cleanup"
    )
    local epochReplacement = coroutine.create(function()
        departureHandshake.OnServerEvent:Fire(player, 710, manifest.version, manifest.fingerprint)
    end)
    assert(coroutine.resume(epochReplacement), "replacement epoch must be reserved independently")
    local otherPlayer = { UserId = 78 }
    departureHandshake.OnServerEvent:Fire(otherPlayer, 800, manifest.version, manifest.fingerprint)
    departureHandshake.OnServerEvent:Fire(
        otherPlayer,
        800,
        manifest.version,
        manifest.fingerprint,
        "ready"
    )
    assert(
        coroutine.status(epochReplacement) == "dead",
        "another player's epoch must not alter the reservation"
    )
    departureHandshake.OnServerEvent:Fire(
        player,
        710,
        manifest.version,
        manifest.fingerprint,
        "ready"
    )
    newestPeer = departureServer:findPeer(player)
    assert(
        newestPeer and offerEpochs[710] == newestPeer.epoch,
        "resumed offers must carry their reserved epoch rather than the global epoch counter"
    )

    assert(
        newestPeer:request(2, bytes("remove pending"), 1, function()
            coroutine.yield()
        end),
        "removal fixture must have a yielding cleanup callback"
    )
    local removing = coroutine.create(function()
        departureServer:removePeer(player)
    end)
    assert(coroutine.resume(removing), "player removal must complete despite yielding cleanup")
    departureHandshake.OnServerEvent:Fire(player, 703, manifest.version, manifest.fingerprint)
    departureHandshake.OnServerEvent:Fire(
        player,
        703,
        manifest.version,
        manifest.fingerprint,
        "ready"
    )
    local rejoinedPeer = departureServer:findPeer(player)
    assert(coroutine.status(removing) == "dead", "retired cleanup must not retain player removal")
    assert(
        rejoinedPeer
            and departureServer:findPeer(player) == rejoinedPeer
            and rejoinedPeer:send(1, bytes("rejoined")),
        "old removal completion must preserve the rejoined player's session"
    )

    assert(
        rejoinedPeer:request(2, bytes("shutdown pending"), 1, function()
            coroutine.yield()
        end),
        "shutdown fixture must have a yielding cleanup callback"
    )
    local shuttingDown = coroutine.create(function()
        departureHandshake.OnServerEvent:Fire(player, 704, manifest.version, manifest.fingerprint)
    end)
    assert(
        coroutine.resume(shuttingDown),
        "shutdown replacement must complete despite yielding cleanup"
    )
    local offerCount = #offers
    departureServer:destroy()
    assert(coroutine.status(shuttingDown) == "dead", "shutdown must not retain replacement cleanup")
    assert(
        #offers == offerCount
            and departureServer:findPeer(player) == nil
            and departureServer:status().state == "CLOSED",
        "closed adapter must not emit a late offer or revive a retired session"
    )
end
