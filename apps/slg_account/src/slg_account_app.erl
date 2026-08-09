-module(slg_account_app).
-behaviour(application).

-export([start/2, stop/1]).

-spec start(application:start_type(), term()) -> {ok, pid()} | {error, term()}.
start(_StartType, _StartArgs) -> slg_account_sup:start_link().

-spec stop(term()) -> ok.
stop(_State) -> ok.
