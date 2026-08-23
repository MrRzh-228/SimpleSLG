-module(slg_world_pathfinding).

%% @doc 有界四方向 A*。Terrain 是从 MySQL 权威 tiles 快照构造的坐标到移动成本映射；
%% 本模块只做确定性计算，不持有 ETS 状态，也不会为路径上的每一格创建 timer。
-export([find/4, duration_seconds/2, terrain_window/4]).

-type coordinate() :: {non_neg_integer(), non_neg_integer()}.
-type result() :: #{path := [coordinate()], total_cost := non_neg_integer(),
    searched_nodes := non_neg_integer()}.

-spec find(coordinate(), coordinate(), #{coordinate() => pos_integer()}, map()) ->
    {ok, result()} | {error, invalid_coordinate | unreachable | path_too_complex}.
find(Start, Target, Terrain, #{max_search_nodes := MaxSearch,
        max_path_length := MaxPath}) when is_map(Terrain), is_integer(MaxSearch),
        MaxSearch > 0, is_integer(MaxPath), MaxPath > 0 ->
    case {maps:is_key(Start, Terrain), maps:is_key(Target, Terrain)} of
        {false, _} -> {error, invalid_coordinate};
        {_, false} -> {error, invalid_coordinate};
        {true, true} when Start =:= Target ->
            {ok, #{path => [Start], total_cost => 0, searched_nodes => 0}};
        {true, true} ->
            Open = gb_sets:singleton({heuristic(Start, Target), 0, 0, Start}),
            search(Open, #{Start => 0}, #{}, #{}, Target, Terrain,
                MaxSearch, MaxPath, 0, 1)
    end;
find(_Start, _Target, _Terrain, _Limits) -> {error, path_too_complex}.

-spec duration_seconds(non_neg_integer(), pos_integer()) -> non_neg_integer().
duration_seconds(0, Speed) when is_integer(Speed), Speed > 0 -> 0;
duration_seconds(Cost, Speed) when is_integer(Cost), Cost > 0,
        is_integer(Speed), Speed > 0 ->
    (Cost + Speed - 1) div Speed.

%% @doc 把 terrain SQL 与 A* 置于同一节点预算。窗口从起终点包围盒开始按环扩张，
%% 任一时刻面积都不超过 max_search_nodes；若最短路径点数已超过任一预算则拒绝查询。
-spec terrain_window(coordinate(), coordinate(), map(), map()) ->
    {ok, map()} | {error, path_too_complex}.
terrain_window({SX, SY}, {TX, TY}, #{width := Width, height := Height},
        #{max_search_nodes := MaxNodes, max_path_length := MaxPath})
        when is_integer(SX), SX >= 0, is_integer(SY), SY >= 0,
        is_integer(TX), TX >= 0, is_integer(TY), TY >= 0,
        is_integer(Width), Width > 0, is_integer(Height), Height > 0,
        is_integer(MaxNodes), MaxNodes > 0, is_integer(MaxPath), MaxPath > 0 ->
    MinX = min(SX, TX), MaxX = max(SX, TX),
    MinY = min(SY, TY), MaxY = max(SY, TY),
    MinimumPoints = abs(TX - SX) + abs(TY - SY) + 1,
    BaseArea = area(MinX, MinY, MaxX, MaxY),
    case SX < Width andalso TX < Width andalso SY < Height andalso TY < Height
            andalso MinimumPoints =< MaxPath andalso BaseArea =< MaxNodes of
        true ->
            Bounds = expand_window(MinX, MinY, MaxX, MaxY, Width, Height, MaxNodes),
            {ok, Bounds#{max_tiles => area(maps:get(min_x, Bounds), maps:get(min_y, Bounds),
                maps:get(max_x, Bounds), maps:get(max_y, Bounds)),
                truncated => not full_world(Bounds, Width, Height)}};
        false -> {error, path_too_complex}
    end;
terrain_window(_Start, _Target, _World, _Limits) -> {error, path_too_complex}.

-spec expand_window(non_neg_integer(), non_neg_integer(), non_neg_integer(),
    non_neg_integer(), pos_integer(), pos_integer(), pos_integer()) -> map().
expand_window(MinX, MinY, MaxX, MaxY, Width, Height, MaxNodes) ->
    Next = #{min_x => max(0, MinX - 1), min_y => max(0, MinY - 1),
        max_x => min(Width - 1, MaxX + 1), max_y => min(Height - 1, MaxY + 1)},
    Current = #{min_x => MinX, min_y => MinY, max_x => MaxX, max_y => MaxY},
    NextArea = area(maps:get(min_x, Next), maps:get(min_y, Next),
        maps:get(max_x, Next), maps:get(max_y, Next)),
    case Next =:= Current orelse NextArea > MaxNodes of
        true -> Current;
        false -> expand_window(maps:get(min_x, Next), maps:get(min_y, Next),
            maps:get(max_x, Next), maps:get(max_y, Next), Width, Height, MaxNodes)
    end.

-spec area(non_neg_integer(), non_neg_integer(), non_neg_integer(), non_neg_integer()) ->
    pos_integer().
area(MinX, MinY, MaxX, MaxY) -> (MaxX - MinX + 1) * (MaxY - MinY + 1).

-spec full_world(map(), pos_integer(), pos_integer()) -> boolean().
full_world(#{min_x := 0, min_y := 0, max_x := MaxX, max_y := MaxY}, Width, Height) ->
    MaxX =:= Width - 1 andalso MaxY =:= Height - 1;
full_world(_Bounds, _Width, _Height) -> false.

-spec search(gb_sets:set(), map(), map(), map(), coordinate(), map(), pos_integer(),
    pos_integer(), non_neg_integer(), non_neg_integer()) ->
    {ok, result()} | {error, unreachable | path_too_complex}.
search(Open, Scores, Parents, Closed, Target, Terrain,
        MaxSearch, MaxPath, Searched, Sequence) ->
    case gb_sets:is_empty(Open) of
        true -> {error, unreachable};
        false ->
            {{_F, G, _Tie, Current}, Rest} = gb_sets:take_smallest(Open),
            case maps:is_key(Current, Closed)
                    orelse maps:get(Current, Scores, infinity) =/= G of
                true -> search(Rest, Scores, Parents, Closed, Target, Terrain,
                    MaxSearch, MaxPath, Searched, Sequence);
                false when Searched >= MaxSearch -> {error, path_too_complex};
                false when Current =:= Target ->
                    Path = rebuild(Current, Parents, []),
                    case length(Path) =< MaxPath of
                        true -> {ok, #{path => Path, total_cost => G,
                            searched_nodes => Searched + 1}};
                        false -> {error, path_too_complex}
                    end;
                false ->
                    Closed1 = Closed#{Current => true},
                    {Open1, Scores1, Parents1, Sequence1} = expand(neighbours(Current), Current,
                        G, Target, Terrain, Closed1, Rest, Scores, Parents, Sequence),
                    search(Open1, Scores1, Parents1, Closed1, Target, Terrain,
                        MaxSearch, MaxPath, Searched + 1, Sequence1)
            end
    end.

-spec expand([coordinate()], coordinate(), non_neg_integer(), coordinate(), map(), map(),
    gb_sets:set(), map(), map(), non_neg_integer()) ->
    {gb_sets:set(), map(), map(), non_neg_integer()}.
expand([], _Current, _G, _Target, _Terrain, _Closed, Open, Scores, Parents, Sequence) ->
    {Open, Scores, Parents, Sequence};
expand([Next | Rest], Current, G, Target, Terrain, Closed, Open, Scores, Parents, Sequence) ->
    case {maps:find(Next, Terrain), maps:is_key(Next, Closed)} of
        {{ok, Cost}, false} when is_integer(Cost), Cost > 0 ->
            Candidate = G + Cost,
            case Candidate < maps:get(Next, Scores, infinity) of
                true ->
                    F = Candidate + heuristic(Next, Target),
                    expand(Rest, Current, G, Target, Terrain, Closed,
                        gb_sets:add({F, Candidate, Sequence, Next}, Open),
                        Scores#{Next => Candidate}, Parents#{Next => Current}, Sequence + 1);
                false -> expand(Rest, Current, G, Target, Terrain, Closed,
                    Open, Scores, Parents, Sequence)
            end;
        _ -> expand(Rest, Current, G, Target, Terrain, Closed,
            Open, Scores, Parents, Sequence)
    end.

-spec neighbours(coordinate()) -> [coordinate()].
neighbours({X, Y}) ->
    lists:filter(fun({NX, NY}) -> NX >= 0 andalso NY >= 0 end,
        [{X, Y - 1}, {X - 1, Y}, {X + 1, Y}, {X, Y + 1}]).

-spec heuristic(coordinate(), coordinate()) -> non_neg_integer().
heuristic({X, Y}, {TX, TY}) -> abs(TX - X) + abs(TY - Y).

-spec rebuild(coordinate(), map(), [coordinate()]) -> [coordinate()].
rebuild(Current, Parents, Acc) ->
    case maps:find(Current, Parents) of
        {ok, Previous} -> rebuild(Previous, Parents, [Current | Acc]);
        error -> [Current | Acc]
    end.
