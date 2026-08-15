import protobuf from "protobufjs";

export type JsonRecord = Record<string, unknown>;

interface RawEnvelope {
  schemaVersion?: number;
  messageType?: string;
  correlationId?: string;
  commandId?: string;
  actorId?: string | number;
  payload?: Uint8Array;
  sentAtMs?: string | number;
}

/**
 * 浏览器只从服务端 proto 副本加载消息定义。uint64 在展示时转成字符串，
 * 避免 JavaScript Number 超过 2^53 后悄悄失真。
 */
export class Protocol {
  private constructor(
    private readonly root: protobuf.Root,
    private readonly envelope: protobuf.Type,
  ) {}

  static async load(): Promise<Protocol> {
    const root = await protobuf.load("/slg_protocol_v1.proto");
    return new Protocol(root, root.lookupType("slg.protocol.v1.Envelope"));
  }

  encode(typeName: string, value: JsonRecord = {}): Uint8Array {
    const type = this.type(typeName);
    const normalized = this.normalize(type, value);
    const error = type.verify(normalized);
    if (error) {
      throw new Error(`${typeName} 参数无效：${error}`);
    }
    return type.encode(type.create(normalized)).finish();
  }

  decode(typeName: string, data: Uint8Array): JsonRecord {
    const type = this.type(typeName);
    return type.toObject(type.decode(data), {
      longs: String,
      enums: String,
      defaults: true,
      arrays: true,
      objects: true,
    }) as JsonRecord;
  }

  encodeEnvelope(fields: Omit<RawEnvelope, "payload"> & { payload: Uint8Array }): Uint8Array {
    return this.envelope.encode(this.envelope.create(fields)).finish();
  }

  decodeEnvelope(data: ArrayBuffer | Uint8Array): RawEnvelope {
    const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
    return this.envelope.decode(bytes) as unknown as RawEnvelope;
  }

  private type(name: string): protobuf.Type {
    return this.root.lookupType(`slg.protocol.v1.${name}`);
  }

  /**
   * 解码时 uint64 必须转为字符串，避免展示层丢失精度；相同 ID 回传时则依据
   * schema 恢复为 protobufjs 的 Long。集中在编码边界可避免每个业务按钮各自转换。
   */
  private normalize(type: protobuf.Type, value: JsonRecord): JsonRecord {
    const normalized: JsonRecord = { ...value };
    for (const field of type.fieldsArray) {
      const current = normalized[field.name];
      if (current === undefined || current === null) continue;
      normalized[field.name] = field.repeated
        ? Array.isArray(current) ? current.map((item) => this.normalizeField(field, item)) : current
        : this.normalizeField(field, current);
    }
    return normalized;
  }

  private normalizeField(field: protobuf.Field, value: unknown): unknown {
    if (field.resolvedType instanceof protobuf.Type && value !== null && typeof value === "object" && !Array.isArray(value)) {
      return this.normalize(field.resolvedType, value as JsonRecord);
    }
    if (!isLongField(field.type)) return value;
    if (typeof value === "number") {
      if (!Number.isSafeInteger(value)) throw new Error(`${field.name} 必须是安全整数或数字字符串`);
      return longFactory().fromNumber(value, isUnsignedLongField(field.type));
    }
    if (typeof value === "string" && /^\d+$/.test(value)) {
      return longFactory().fromString(value, isUnsignedLongField(field.type));
    }
    return value;
  }
}

function isLongField(type: string): boolean {
  return ["int64", "uint64", "sint64", "fixed64", "sfixed64"].includes(type);
}

function isUnsignedLongField(type: string): boolean {
  return type === "uint64" || type === "fixed64";
}

/** protobufjs 的声明遗漏了 Long 静态工厂方法；运行时依赖已提供该稳定 API。 */
function longFactory(): { fromNumber(value: number, unsigned: boolean): unknown; fromString(value: string, unsigned: boolean): unknown } {
  return protobuf.util.Long as unknown as { fromNumber(value: number, unsigned: boolean): unknown; fromString(value: string, unsigned: boolean): unknown };
}
