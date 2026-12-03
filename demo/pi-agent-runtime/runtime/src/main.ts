import process from "node:process";

import grpc from "@grpc/grpc-js";
import protoLoader from "@grpc/proto-loader";

import { AgentRuntimeServer } from "./runtime-server.js";

const port = runtimePort(process.argv.slice(2)) ?? Number.parseInt(process.env.PORT || "9092", 10);
const protoPath = process.env.KRUNTIME_RUNTIME_PROTO || "/app/proto/runtime.proto";
const definition = protoLoader.loadSync(protoPath, { keepCase: false, longs: String, enums: String, defaults: true, oneofs: true });
interface RuntimeProtoPackage {
  executor: {
    v1: {
      Runtime: { service: grpc.ServiceDefinition };
      SessionRuntime: { service: grpc.ServiceDefinition };
    };
  };
}

const runtime = (grpc.loadPackageDefinition(definition) as unknown as RuntimeProtoPackage).executor.v1;
const implementation = new AgentRuntimeServer();
const server = new grpc.Server();
server.addService(runtime.Runtime.service, implementation.runtimeService());
server.addService(runtime.SessionRuntime.service, implementation.sessionService());

await new Promise<void>((resolve, reject) => {
  server.bindAsync(`0.0.0.0:${port}`, grpc.ServerCredentials.createInsecure(), (error) => error ? reject(error) : resolve());
});
server.start();
process.stdout.write(`Pi agent Runtime listening on port ${port}\n`);

for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => server.tryShutdown(() => process.exit(0)));
}

function runtimePort(arguments_: string[]): number | undefined {
  for (const argument of arguments_) {
    if (!argument.startsWith("--port=")) continue;
    const port = Number.parseInt(argument.slice("--port=".length), 10);
    if (Number.isInteger(port) && port > 0 && port <= 65535) return port;
  }
  return undefined;
}
