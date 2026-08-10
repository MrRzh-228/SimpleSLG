-module(slg_player_spawn).

%% @doc 将账号稳定映射到默认世界出生网格。网格间距覆盖 3x3 初始领地，重试不会改变坐标。

-export([coordinate/2]).

-spec coordinate(pos_integer(), map()) -> {ok, {non_neg_integer(), non_neg_integer()}} |
    {error, world_full}.
coordinate(AccountId, #{width := Width, height := Height, spawn_margin := Margin,
        spawn_spacing := Spacing}) when is_integer(AccountId), AccountId > 0 ->
    MaxX = Width - Margin - 1,
    MaxY = Height - Margin - 1,
    Columns = ((MaxX - Margin) div Spacing) + 1,
    Rows = ((MaxY - Margin) div Spacing) + 1,
    Index = AccountId - 1,
    case Index < Columns * Rows of
        true ->
            X = Margin + (Index rem Columns) * Spacing,
            Y = Margin + (Index div Columns) * Spacing,
            {ok, {X, Y}};
        false -> {error, world_full}
    end.
