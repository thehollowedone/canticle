--!strict

local requireFromDisk: any = require
local Shared = if script
    then require(game:GetService("ReplicatedStorage").Packages.Canticle)
    else requireFromDisk("../src/Transport")

local Admission = if script
    then require(script.Parent.TransportAdmission)
    else requireFromDisk("./TransportAdmission")
local AttemptAdmission = if script
    then require(script.Parent.TransportAttemptAdmission)
    else requireFromDisk("./TransportAttemptAdmission")
local DenialScopes = if script
    then require(script.Parent.TransportDenialScopes)
    else requireFromDisk("./TransportDenialScopes")
local RemoteServer = if script
    then require(script.Parent.TransportRemoteServer)
    else requireFromDisk("./TransportRemoteServer")

local Metrics = table.clone(Shared.Metrics)
function Metrics.new(): any
    return Shared.Metrics.new(DenialScopes)
end

local Remote = table.freeze({
    client = Shared.Remote.client,
    server = RemoteServer.server,
})

local Server = table.clone(Shared)
Server.Admission = Admission
Server.AttemptAdmission = AttemptAdmission
Server.Metrics = table.freeze(Metrics)
Server.Remote = Remote

return table.freeze(Server)
