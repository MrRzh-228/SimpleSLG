-module(slg_gateway_health_handler).
-behaviour(cowboy_handler).

%% @doc 对外健康接口，只输出可公开的容量和拓扑摘要，不暴露 cookie、token 或连接配置。

-export([init/2]).

init(Req0, Mode) ->
    case cowboy_req:method(Req0) of
        <<"GET">> ->
            CorrelationId = correlation_id(Req0),
            {Status, Health} = health(Mode),
            Body = iolist_to_binary(json:encode(Health#{
                schema_version => 1, correlation_id => CorrelationId})),
            Req = cowboy_req:reply(Status, #{<<"content-type">> => <<"application/json">>,
                <<"cache-control">> => <<"no-store">>,
                <<"x-slg-schema-version">> => <<"1">>,
                <<"x-correlation-id">> => CorrelationId}, Body, Req0),
            {ok, Req, Mode};
        _ ->
            Req = cowboy_req:reply(405, #{<<"allow">> => <<"GET">>}, <<>>, Req0),
            {ok, Req, Mode}
    end.

-spec health(live | ready) -> {200 | 503, map()}.
health(live) -> {200, public_health()};
health(ready) ->
    Health = public_health(),
    WorldHealth = slg_gateway_world_client:health(),
    SchedulerHealth = slg_gateway_scheduler_client:health(),
    ReadyHealth = maps:merge(maps:merge(Health, WorldHealth), SchedulerHealth),
    DeliveryRunning = maps:get(running, maps:get(delivery_admission, Health), false),
    SchedulerNodes = maps:get(scheduler_nodes, SchedulerHealth, 0),
    SchedulerReady = maps:get(scheduler_ready, SchedulerHealth, false),
    ok = slg_gateway_session_metrics:scheduler_readiness(SchedulerNodes, SchedulerReady),
    case {slg_gateway_account_client:health(), maps:get(world_ready, WorldHealth),
            DeliveryRunning, SchedulerReady} of
        {{ok, #{ready := true}}, true, true, true} ->
            {200, ReadyHealth#{status => <<"ready">>}};
        _ -> {503, ReadyHealth#{status => <<"not_ready">>}}
    end.

-spec public_health() -> map().
public_health() ->
    Health = slg_gateway_api:health(),
    Listener = case maps:get(listener, Health) of
        {ok, Port} -> Port;
        {error, _} -> null
    end,
    Admission0 = maps:get(auth_admission, Health),
    Admission = Admission0#{status => atom_to_binary(maps:get(status, Admission0))},
    DeliveryAdmission = maps:get(delivery_admission, Health),
    #{status => <<"up">>, application => <<"slg_gateway">>,
        node => atom_to_binary(maps:get(node, Health)),
        connected_nodes => [atom_to_binary(Node) || Node <- maps:get(connected_nodes, Health)],
        otp_release => list_to_binary(maps:get(otp_release, Health)),
        listener_port => Listener,
        auth_admission => Admission,
        delivery_admission => DeliveryAdmission,
        logic_nodes => maps:get(logic_nodes, Health),
        scheduler_nodes => length(slg_gateway_scheduler_client:scheduler_nodes())}.

-spec correlation_id(cowboy_req:req()) -> binary().
correlation_id(Req) ->
    case cowboy_req:header(<<"x-correlation-id">>, Req) of
        Value when is_binary(Value), byte_size(Value) > 0, byte_size(Value) =< 64 ->
            case re:run(Value, <<"^[A-Za-z0-9._:-]+$">>, [{capture, none}]) of
                match -> Value;
                nomatch -> generated_correlation_id()
            end;
        _ -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase)
    end.

-spec generated_correlation_id() -> binary().
generated_correlation_id() -> binary:encode_hex(crypto:strong_rand_bytes(16), lowercase).
