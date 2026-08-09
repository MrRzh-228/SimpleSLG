#!/usr/bin/env escript
%%! -noshell

main([]) ->
    %% 生成文件由 proto 单一来源重建，禁止直接修改 slg_protocol_v1_pb.erl。
    Root = filename:dirname(filename:dirname(escript:script_name())),
    GpbEbin = filename:join([Root, "_build", "default", "lib", "gpb", "ebin"]),
    true = code:add_patha(GpbEbin),
    Proto = filename:join([Root, "apps", "slg_protocol", "priv", "proto",
        "slg_protocol_v1.proto"]),
    Output = filename:join([Root, "apps", "slg_protocol", "src"]),
    Options = [{o_erl, Output}, maps, strings_as_binaries, {verify, always},
        {module_name, "slg_protocol_v1_pb"}],
    case gpb_compile:file(Proto, Options) of
        ok -> ok;
        {error, Reason} ->
            io:format(standard_error, "Protocol generation failed: ~p~n", [Reason]),
            halt(1)
    end;
main(_Args) ->
    io:format(standard_error, "Usage: escript tools/generate_protocol.escript~n", []),
    halt(2).
