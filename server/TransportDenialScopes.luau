--!strict

local scopes: { [string]: boolean } = {
    peer_packets = true,
    ingress_packets = true,
    peer_raw_bytes = true,
    peer_expanded_bytes = true,
    peer_route_raw_bytes = true,
    peer_route_expanded_bytes = true,
    shared_route_raw_bytes = true,
    shared_route_expanded_bytes = true,
    shared_route_packets = true,
    global_raw_bytes = true,
    global_expanded_bytes = true,
    global_packets = true,
    request_capacity = true,
    callback_capacity = true,
    invalid_admission = true,
    attempt_peer_packets = true,
    attempt_peer_raw_bytes = true,
    attempt_global_packets = true,
    attempt_global_raw_bytes = true,
}

return table.freeze(scopes)
