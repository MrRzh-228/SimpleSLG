-module(slg_player_config).

%% @doc 第 5 周角色初始化只从版本化游戏配置读取数值，避免在 Saga 或进程 callback 中散落平衡参数。

-export([world/0, initial_resources/0, initial_buildings/0,
    initial_city_name/0, initial_troop_units/0, init_owner_instance_id/0,
    owner_instance_id/0, new_session_owner_id/0,
    lease_duration_seconds/0, lease_renew_interval_ms/0,
    max_pending_io_requests/0, io_module/0, building_upgrade_rule/1,
    building_upgrade_max_level/0]).

-define(OWNER_INSTANCE_KEY, {?MODULE, owner_instance_id}).

-spec world() -> map().
world() ->
    Config = slg_core_config:get([<<"world">>]),
    #{world_id => maps:get(<<"default_world_id">>, Config),
        world_name => maps:get(<<"default_world_name">>, Config),
        width => maps:get(<<"width">>, Config),
        height => maps:get(<<"height">>, Config),
        spawn_margin => maps:get(<<"spawn_margin">>, Config),
        spawn_spacing => maps:get(<<"spawn_spacing">>, Config),
        territory_radius => maps:get(<<"territory_radius">>, Config)}.

-spec initial_resources() -> [map()].
initial_resources() ->
    Types = slg_core_config:get([<<"resources">>, <<"types">>]),
    Initial = slg_core_config:get([<<"resources">>, <<"initial">>]),
    [resource(Type, maps:get(Type, Initial)) || Type <- Types].

-spec resource(binary(), map()) -> map().
resource(Type, Values) ->
    #{resource_type => Type,
        amount => maps:get(<<"amount">>, Values),
        capacity => maps:get(<<"capacity">>, Values),
        rate_per_second => maps:get(<<"rate_per_second">>, Values)}.

-spec initial_buildings() -> [map()].
initial_buildings() ->
    [#{slot_no => maps:get(<<"slot">>, Building),
        building_type => maps:get(<<"type">>, Building),
        level => maps:get(<<"level">>, Building)} ||
        Building <- slg_core_config:get([<<"registration">>, <<"buildings">>])].

-spec initial_city_name() -> binary().
initial_city_name() -> slg_core_config:get([<<"registration">>, <<"city_name">>]).

-spec initial_troop_units() -> non_neg_integer().
initial_troop_units() ->
    slg_core_config:get([<<"registration">>, <<"initial_troop_units">>]).

%% @doc 建筑升级数值只从版本化配置读取；调用方不得把客户端价格或时长带入事务。
-spec building_upgrade_rule(binary()) -> map().
building_upgrade_rule(BuildingType) ->
    Rules = slg_core_config:get([<<"building_upgrades">>, <<"rules">>]),
    maps:get(BuildingType, Rules).

-spec building_upgrade_max_level() -> pos_integer().
building_upgrade_max_level() ->
    slg_core_config:get([<<"building_upgrades">>, <<"max_level">>]).

%% @doc 同一 BEAM 启动周期使用稳定 owner instance；节点重启后换 ID，必须经租约接管递增 epoch。
-spec init_owner_instance_id() -> ok.
init_owner_instance_id() ->
    case persistent_term:get(?OWNER_INSTANCE_KEY, undefined) of
        undefined ->
            %% 数据库 owner 字段有固定上限，实例 ID 使用固定长度随机值，避免长节点名截断。
            InstanceId = binary:encode_hex(crypto:strong_rand_bytes(16), lowercase),
            persistent_term:put(?OWNER_INSTANCE_KEY, InstanceId);
        _ -> ok
    end.

-spec owner_instance_id() -> binary().
owner_instance_id() -> persistent_term:get(?OWNER_INSTANCE_KEY).

%% @doc 每次玩家进程启动生成独立 incarnation。相同 BEAM 内的快速恢复会用实例前缀
%% 识别可接管关系，但数据库写入始终携带完整 incarnation，从而 fencing 旧 I/O worker。
-spec new_session_owner_id() -> binary().
new_session_owner_id() ->
    InstanceId = owner_instance_id(),
    Nonce = binary:encode_hex(crypto:strong_rand_bytes(16), lowercase),
    <<InstanceId/binary, $:, Nonce/binary>>.

-spec lease_duration_seconds() -> pos_integer().
lease_duration_seconds() -> positive_env(lease_duration_seconds, 15).

-spec lease_renew_interval_ms() -> pos_integer().
lease_renew_interval_ms() ->
    Interval = positive_env(lease_renew_interval_ms, 5000),
    true = Interval < lease_duration_seconds() * 1000,
    Interval.

%% @doc 单玩家只允许有界数量的等待请求，防止慢 MySQL 将 mailbox 转换成无上限内存占用。
-spec max_pending_io_requests() -> pos_integer().
max_pending_io_requests() ->
    Value = positive_env(max_pending_io_requests, 32),
    true = Value =< 128,
    Value.

%% @doc 阻塞 I/O provider 可替换仅用于确定性故障测试；production 默认始终进入 MySQL repository。
-spec io_module() -> module().
io_module() ->
    case application:get_env(slg_player, io_module, slg_player_repository) of
        Module when is_atom(Module) -> Module;
        _ -> error({invalid_player_config, io_module})
    end.

-spec positive_env(atom(), pos_integer()) -> pos_integer().
positive_env(Key, Default) ->
    case application:get_env(slg_player, Key, Default) of
        Value when is_integer(Value), Value > 0 -> Value;
        _ -> error({invalid_player_config, Key})
    end.
