-module(slg_player_io).

%% @doc 玩家 owner 的阻塞 MySQL 操作边界。
%% production 由 repository 实现；测试可替换 provider，显式控制慢 I/O 与崩溃时序。

-callback settle_resources(pos_integer(), binary(), pos_integer(), non_neg_integer()) ->
    {ok, #{resources := [map()], troops := [map()]}} | {error, map()}.
-callback renew_lease(pos_integer(), binary(), pos_integer(), pos_integer()) ->
    {ok, pos_integer()} | {error, map()}.
-callback start_building_upgrade(pos_integer(), binary(), pos_integer(), map(), non_neg_integer()) ->
    {ok, map()} | {error, map()}.
