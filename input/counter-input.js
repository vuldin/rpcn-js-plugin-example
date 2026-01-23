#!/usr/bin/env node

/**
 * Counter Input Plugin for Redpanda Connect
 *
 * This input generates sequential numbered messages.
 * It demonstrates the BatchInputService gRPC interface.
 */

import grpc from '@grpc/grpc-js';
import protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'url';
import { dirname, join } from 'path';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// Load proto definitions
const PROTO_PATH = join(__dirname, '../proto/redpanda/runtime/v1alpha1/input.proto');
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
    ]
  }
);

const proto = grpc.loadPackageDefinition(packageDefinition);

// Helper functions (same as processor example)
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

// Input implementation
class CounterInput {
  constructor(config) {
    this.maxCount = config?.max_count || 100;
    this.delayMs = config?.delay_ms || 1000;
    this.counter = 0;
    this.connected = false;
    this.pendingAcks = new Map();
    console.log(`Counter input initialized: max_count=${this.maxCount}, delay_ms=${this.delayMs}`);
  }

  async connect() {
    console.log('Counter input connecting');
    this.connected = true;
    this.counter = 0;
  }

  async readBatch() {
    if (!this.connected) {
      throw new Error('Not connected');
    }

    // Check if we've reached the max count
    if (this.counter >= this.maxCount) {
      // Return EndOfInput error
      return {
        batch: { messages: [] },
        error: {
          message: 'End of input reached',
          detail: 'end_of_input',
          end_of_input: {}
        }
      };
    }

    // Generate a batch of messages (batch size of 1 for simplicity)
    const batchId = Date.now();
    const message = {
      payload: {
        counter: this.counter,
        message: `Message number ${this.counter}`,
        timestamp: new Date().toISOString()
      },
      metadata: {
        source: 'counter_input',
        batch_id: batchId.toString()
      }
    };

    this.counter++;

    // Store ack callback
    const ackPromise = new Promise((resolve, reject) => {
      this.pendingAcks.set(batchId, { resolve, reject });
    });

    // Simulate delay
    if (this.delayMs > 0) {
      await new Promise(resolve => setTimeout(resolve, this.delayMs));
    }

    console.log(`Generated message ${this.counter - 1}/${this.maxCount}`);

    return {
      batch_id: batchId,
      batch: {
        messages: [messageToProto(message)]
      },
      ackPromise
    };
  }

  async ack(batchId, error) {
    const pending = this.pendingAcks.get(batchId);
    if (pending) {
      this.pendingAcks.delete(batchId);
      if (error && error.message) {
        console.log(`Batch ${batchId} nacked: ${error.message}`);
        pending.reject(new Error(error.message));
      } else {
        console.log(`Batch ${batchId} acked`);
        pending.resolve();
      }
    }
  }

  async close() {
    console.log('Counter input closing');
    this.connected = false;
  }
}

// gRPC service implementation
let input = null;
let autoReplayNacks = true;

const service = {
  Init: (call, callback) => {
    try {
      const config = protoToValue(call.request.config);
      input = new CounterInput(config);
      callback(null, {
        error: null,
        auto_replay_nacks: autoReplayNacks
      });
    } catch (err) {
      callback(null, {
        error: { message: err.message },
        auto_replay_nacks: false
      });
    }
  },

  Connect: async (call, callback) => {
    try {
      if (!input) {
        return callback(null, { error: { message: 'Input not initialized' } });
      }

      await input.connect();
      callback(null, { error: null });
    } catch (err) {
      callback(null, { error: { message: err.message } });
    }
  },

  ReadBatch: async (call, callback) => {
    try {
      if (!input) {
        return callback(null, {
          batch_id: 0,
          batch: { messages: [] },
          error: { message: 'Input not initialized' }
        });
      }

      const result = await input.readBatch();

      // Check for EndOfInput
      if (result.error && result.error.detail === 'end_of_input') {
        return callback(null, {
          batch_id: 0,
          batch: { messages: [] },
          error: {
            message: result.error.message,
            end_of_input: {}
          }
        });
      }

      callback(null, {
        batch_id: result.batch_id,
        batch: result.batch,
        error: null
      });
    } catch (err) {
      callback(null, {
        batch_id: 0,
        batch: { messages: [] },
        error: { message: err.message }
      });
    }
  },

  Ack: async (call, callback) => {
    try {
      if (!input) {
        return callback(null, { error: { message: 'Input not initialized' } });
      }

      const batchId = call.request.batch_id;
      const error = call.request.error;

      await input.ack(batchId, error);
      callback(null, { error: null });
    } catch (err) {
      callback(null, { error: { message: err.message } });
    }
  },

  Close: async (call, callback) => {
    try {
      if (input) {
        await input.close();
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
    proto.redpanda.runtime.v1alpha1.BatchInputService.service,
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
