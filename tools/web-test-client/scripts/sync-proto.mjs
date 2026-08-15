import { copyFile, mkdir } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const source = resolve(here, "../../../apps/slg_protocol/priv/proto/slg_protocol_v1.proto");
const target = resolve(here, "../public/slg_protocol_v1.proto");

await mkdir(dirname(target), { recursive: true });
await copyFile(source, target);
console.log("已同步服务端 Protobuf 契约到 public/slg_protocol_v1.proto");
