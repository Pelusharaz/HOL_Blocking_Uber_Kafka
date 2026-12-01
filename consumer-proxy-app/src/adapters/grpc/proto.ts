import path from 'node:path';
import { fileURLToPath } from 'node:url';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';

const here = path.dirname(fileURLToPath(import.meta.url));
export const PROTO_ROOT = path.resolve(here, '../../../proto');

const options: protoLoader.Options = {
  keepCase: false, // snake_case in .proto -> camelCase in JS
  longs: Number, // offsets/timestamps fit in 2^53 for this prototype
  enums: String,
  defaults: true,
  oneofs: true,
  includeDirs: [PROTO_ROOT],
};

function load(file: string): grpc.GrpcObject {
  const def = protoLoader.loadSync(path.join(PROTO_ROOT, 'consumerproxy/v1', file), options);
  return grpc.loadPackageDefinition(def);
}

type Ns = { consumerproxy: { v1: Record<string, unknown> } };

export const deliveryProto = load('delivery.proto') as unknown as Ns;
export const adminProto = load('admin.proto') as unknown as Ns;

export const MessageDeliveryService = (deliveryProto.consumerproxy.v1.MessageDelivery as grpc.ServiceClientConstructor);
export const ProxyAdminService = (adminProto.consumerproxy.v1.ProxyAdmin as grpc.ServiceClientConstructor);
