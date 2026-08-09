-module(slg_core_boot).

-export([start/0, parse_applications/1]).

-spec start() -> ok.
start() ->
    Apps = parse_applications(os:getenv("SLG_APPS")),
    lists:foreach(fun ensure_started/1, Apps),
    logger:notice(#{event => slg_node_started, node => node(), applications => Apps}),
    ok.

-spec parse_applications(false | string()) -> [atom()].
parse_applications(false) ->
    [];
parse_applications(Value) when is_list(Value) ->
    [list_to_atom(string:trim(App)) || App <- string:lexemes(Value, ","), string:trim(App) =/= []].

-spec ensure_started(atom()) -> ok.
ensure_started(App) ->
    case application:ensure_all_started(App) of
        {ok, _Started} ->
            ok;
        {error, Reason} ->
            logger:critical(#{event => application_start_failed, application => App, reason => Reason}),
            erlang:error({application_start_failed, App, Reason})
    end.
