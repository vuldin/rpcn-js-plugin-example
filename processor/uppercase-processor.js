#!/usr/bin/env node

/**
 * Uppercase Processor Plugin for Redpanda Connect
 *
 * This processor converts message payloads to uppercase.
 * It demonstrates the BatchProcessorService gRPC interface.
 */

import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// Load proto definitions
const PROTO_PATH = join(__dirname, '../proto/redpanda/runtime/v1alpha1/processor.proto');
const MESSAGE_PROTO_PATH = join(__dirname, '../proto/redpanda/runtime/v1alpha1/message.proto');

const packageDefinition = protoLoader.loadSync(
  [PROTO_PATH, MESSAGE_PROTO_PATH],
  {
    keepCase: true,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    includeDirs: [
      join(__dirname, '../proto'),
      // Add system proto paths if needed
    ]
  }
);

const proto = grpc.loadPackageDefinition(packageDefinition);

// Helper functions to convert between proto and JS
function protoToValue(protoValue) {
  if (!protoValue || !protoValue.kind) return null;

  switch (protoValue.kind) {
    case 'null_value':
      return null;
    case 'string_value':
      return protoValue.string_value;
    case 'integer_value':
      return parseInt(protoValue.integer_value);
    case 'double_value':
      return protoValue.double_value;
    case 'bool_value':
      return protoValue.bool_value;
    case 'bytes_value':
      return protoValue.bytes_value;
    case 'struct_value':
      const obj = {};
      if (protoValue.struct_value && protoValue.struct_value.fields) {
        for (const [key, val] of Object.entries(protoValue.struct_value.fields)) {
          obj[key] = protoToValue(val);
        }
      }
      return obj;
    case 'list_value':
      return protoValue.list_value?.values?.map(protoToValue) || [];
    default:
      return null;
  }
}

function valueToProto(value) {
  if (value === null || value === undefined) {
    return { kind: 'null_value', null_value: 'NULL_VALUE' };
  }

  if (typeof value === 'string') {
    return { kind: 'string_value', string_value: value };
  }

  if (typeof value === 'number') {
    if (Number.isInteger(value)) {
      return { kind: 'integer_value', integer_value: value };
    }
    return { kind: 'double_value', double_value: value };
  }

  if (typeof value === 'boolean') {
    return { kind: 'bool_value', bool_value: value };
  }

  if (Buffer.isBuffer(value)) {
    return { kind: 'bytes_value', bytes_value: value };
  }

  if (Array.isArray(value)) {
    return {
      kind: 'list_value',
      list_value: {
        values: value.map(valueToProto)
      }
    };
  }

  if (typeof value === 'object') {
    const fields = {};
    for (const [key, val] of Object.entries(value)) {
      fields[key] = valueToProto(val);
    }
    return {
      kind: 'struct_value',
      struct_value: { fields }
    };
  }

  return { kind: 'null_value', null_value: 'NULL_VALUE' };
}

function protoToMessage(protoMsg) {
  const msg = {
    metadata: {}
  };

  if (protoMsg.payload === 'bytes') {
    msg.payload = protoMsg.bytes;
  } else if (protoMsg.payload === 'structured') {
    msg.payload = protoToValue(protoMsg.structured);
  }

  if (protoMsg.metadata && protoMsg.metadata.fields) {
    for (const [key, val] of Object.entries(protoMsg.metadata.fields)) {
      msg.metadata[key] = protoToValue(val);
    }
  }

  if (protoMsg.error && protoMsg.error.message) {
    msg.error = protoMsg.error.message;
  }

  return msg;
}

function messageToProto(msg) {
  const protoMsg = {
    metadata: {
      fields: {}
    }
  };

  // Handle payload
  if (Buffer.isBuffer(msg.payload)) {
    protoMsg.payload = 'bytes';
    protoMsg.bytes = msg.payload;
  } else if (typeof msg.payload === 'string') {
    protoMsg.payload = 'bytes';
    protoMsg.bytes = Buffer.from(msg.payload);
  } else {
    protoMsg.payload = 'structured';
    protoMsg.structured = valueToProto(msg.payload);
  }

  // Handle metadata
  if (msg.metadata) {
    for (const [key, val] of Object.entries(msg.metadata)) {
      protoMsg.metadata.fields[key] = valueToProto(val);
    }
  }

  // Handle error
  if (msg.error) {
    protoMsg.error = { message: msg.error };
  }

  return protoMsg;
}

// Processor implementation
class UppercaseProcessor {
  constructor(config) {
    this.config = config;
    console.log('Uppercase processor initialized with config:', config);
  }

  async processBatch(batch) {
    const processedMessages = batch.messages.map(protoMsg => {
      const msg = protoToMessage(protoMsg);

      // Process the message - convert to uppercase
      if (Buffer.isBuffer(msg.payload)) {
        msg.payload = Buffer.from(msg.payload.toString('utf-8').toUpperCase());
      } else if (typeof msg.payload === 'string') {
        msg.payload = msg.payload.toUpperCase();
      } else if (typeof msg.payload === 'object') {
        // For structured data, convert string values to uppercase
        msg.payload = this.uppercaseObject(msg.payload);
      }

      return messageToProto(msg);
    });

    return [{ messages: processedMessages }];
  }

  uppercaseObject(obj) {
    if (typeof obj === 'string') {
      return obj.toUpperCase();
    }
    if (Array.isArray(obj)) {
      return obj.map(item => this.uppercaseObject(item));
    }
    if (obj && typeof obj === 'object') {
      const result = {};
      for (const [key, value] of Object.entries(obj)) {
        result[key] = this.uppercaseObject(value);
      }
      return result;
    }
    return obj;
  }

  async close() {
    console.log('Uppercase processor closing');
  }
}

// gRPC service implementation
let processor = null;

const service = {
  Init: (call, callback) => {
    try {
      const config = protoToValue(call.request.config);
      processor = new UppercaseProcessor(config);
      callback(null, { error: null });
    } catch (err) {
      callback(null, { error: { message: err.message } });
    }
  },

  ProcessBatch: async (call, callback) => {
    try {
      if (!processor) {
        return callback(null, {
          batches: [],
          error: { message: 'Processor not initialized' }
        });
      }

      const batches = await processor.processBatch(call.request.batch);
      callback(null, { batches, error: null });
    } catch (err) {
      callback(null, {
        batches: [],
        error: { message: err.message }
      });
    }
  },

  Close: async (call, callback) => {
    try {
      if (processor) {
        await processor.close();
      }
      callback(null, { error: null });
    } catch (err) {
      callback(null, { error: { message: err.message } });
    }
  }
};

// Start gRPC server
function main() {
  const version = process.env.REDPANDA_CONNECT_PLUGIN_VERSION || '1';
  if (version !== '1') {
    console.error(`Unsupported plugin version: ${version}`);
    process.exit(1);
  }

  const addr = process.env.REDPANDA_CONNECT_PLUGIN_ADDRESS;
  if (!addr) {
    console.error('REDPANDA_CONNECT_PLUGIN_ADDRESS not set');
    process.exit(1);
  }

  console.log('Successfully loaded Redpanda Connect RPC plugin');

  const server = new grpc.Server();
  server.addService(
    proto.redpanda.runtime.v1alpha1.BatchProcessorService.service,
    service
  );

  server.bindAsync(
    addr,
    grpc.ServerCredentials.createInsecure(),
    (err, port) => {
      if (err) {
        console.error('Failed to bind server:', err);
        process.exit(1);
      }

      console.log(`gRPC server listening on ${addr}`);
      server.start();
    }
  );

  // Handle shutdown
  process.on('SIGINT', () => {
    console.log('Received SIGINT, shutting down');
    server.tryShutdown(() => {
      process.exit(0);
    });
  });

  process.on('SIGTERM', () => {
    console.log('Received SIGTERM, shutting down');
    server.forceShutdown();
    process.exit(0);
  });
}

main();
