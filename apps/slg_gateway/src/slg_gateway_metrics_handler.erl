-module(slg_gateway_metrics_handler).
-behaviour(cowboy_handler).

%% @doc Prometheus 文本暴露端点。
%% 每个 release 只输出本节点已注册的指标，避免 Gateway 聚合远端状态形成新的单点。

-export([init/2]).

-spec init(cowboy_req:req(), term()) -> {ok, cowboy_req:req(), term()}.
init(Req0, State) ->
    case cowboy_req:method(Req0) of
        <<"GET">> ->
            Body = prometheus_text_format:format(),
            Req = cowboy_req:reply(200, #{
                <<"content-type">> => <<"text/plain; version=0.0.4; charset=utf-8">>,
                <<"cache-control">> => <<"no-store">>
            }, Body, Req0),
            {ok, Req, State};
        _ ->
            Req = cowboy_req:reply(405, #{<<"allow">> => <<"GET">>}, <<>>, Req0),
            {ok, Req, State}
    end.
