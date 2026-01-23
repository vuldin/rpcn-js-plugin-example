# Redpanda Connect NodeJS Plugin Examples

Examples of custom Redpanda Connect plugins using raw gRPC in NodeJS.

Both plugins have been tested and verified:
- ✅ **Uppercase Processor** - Converts messages to uppercase
- ✅ **Counter Input** - Generates sequential numbered messages

## Quick Start (5 Minutes)

### Prerequisites

- Node.js 18+ installed
- Redpanda Connect (v4.56.0+) installed
- Basic understanding of gRPC

### 1. Install Dependencies

```bash
npm install
```

### 2. Test the Processor Plugin

```bash
# Test uppercase processor
echo "hello world" | rpk connect run \
  --rpc-plugins processor/plugin.yaml \
  examples/processor-example.yaml
```

**Expected Output:** `HELLO WORLD`

### 3. Test the Input Plugin

```bash
# Test counter input
rpk connect run \
  --rpc-plugins input/plugin.yaml \
  examples/input-example.yaml
```

**Expected Output:** 10 JSON messages with sequential counters:
```json
{"counter":0,"message":"Message number 0","timestamp":"2026-01-22T..."}
{"counter":1,"message":"Message number 1","timestamp":"2026-01-22T..."}
...
```

### 4. Combine Both Plugins

```bash
# Run both together
rpk connect run \
  --rpc-plugins processor/plugin.yaml \
  --rpc-plugins input/plugin.yaml \
  examples/combined-example.yaml
```

This generates messages and converts them to uppercase!

## Overview

Redpanda Connect supports dynamic plugins via gRPC over Unix sockets. This allows you to write plugins in any language that supports gRPC, including NodeJS.

### What's Included

- **Uppercase Processor** (`processor/uppercase-processor.js`) - 321 lines
  - Converts message payloads to uppercase
  - Demonstrates BatchProcessorService implementation

- **Counter Input** (`input/counter-input.js`) - 394 lines
  - Generates sequential numbered messages
  - Demonstrates BatchInputService implementation
  - Configurable count and delay

- **Proto Definitions** (`proto/redpanda/runtime/v1alpha1/`)
  - Complete protocol buffer definitions from Redpanda Connect

## Architecture

### Proto Definitions

Located in `proto/redpanda/runtime/v1alpha1/`:
- `processor.proto` - Defines BatchProcessorService (lines 29-59)
- `input.proto` - Defines BatchInputService (lines 29-71)
- `output.proto` - Defines BatchOutputService
- `message.proto` - Defines Message and MessageBatch types (lines 85-93)

### Environment Variables

Plugins receive configuration via environment variables (automatically set by Redpanda Connect):
- `REDPANDA_CONNECT_PLUGIN_ADDRESS` - Unix socket address (e.g., `unix:///tmp/plugin.sock`)
- `REDPANDA_CONNECT_PLUGIN_VERSION` - Plugin protocol version (currently "1")

### Plugin Lifecycle

1. **Startup**: Redpanda Connect spawns the NodeJS process
2. **Environment**: Sets `REDPANDA_CONNECT_PLUGIN_ADDRESS` environment variable
3. **gRPC Server**: Plugin starts gRPC server on the Unix socket
4. **Communication**: Redpanda Connect calls gRPC methods (Init, ProcessBatch, etc.)
5. **Shutdown**: Plugin receives SIGTERM and cleans up gracefully

### Message Flow

**Processor:**
```
Input → ProcessBatch(batch) → Your Transform Logic → ProcessBatch Response → Output
```

**Input:**
```
Your Generator → ReadBatch Response → Pipeline → Ack(batch_id) → Your Generator
```

## Protocol Services

### BatchProcessorService

```protobuf
service BatchProcessorService {
  rpc Init(BatchProcessorInitRequest) returns (BatchProcessorInitResponse);
  rpc ProcessBatch(BatchProcessorProcessBatchRequest) returns (BatchProcessorProcessBatchResponse);
  rpc Close(BatchProcessorCloseRequest) returns (BatchProcessorCloseResponse);
}
```

**Lifecycle:**
1. **Init** - Called once with configuration
2. **ProcessBatch** - Called for each message batch
3. **Close** - Called on shutdown

### BatchInputService

```protobuf
service BatchInputService {
  rpc Init(BatchInputInitRequest) returns (BatchInputInitResponse);
  rpc Connect(BatchInputConnectRequest) returns (BatchInputConnectResponse);
  rpc ReadBatch(BatchInputReadRequest) returns (BatchInputReadResponse);
  rpc Ack(BatchInputAckRequest) returns (BatchInputAckResponse);
  rpc Close(BatchInputCloseRequest) returns (BatchInputCloseResponse);
}
```

**Lifecycle:**
1. **Init** - Called once with configuration
2. **Connect** - Establish connection to data source
3. **ReadBatch** - Read messages (blocking until data available)
4. **Ack** - Acknowledge message processing
5. **Close** - Called on shutdown

## Message Structure

Messages have the following structure in JavaScript:

```javascript
{
  payload: {
    bytes: Buffer,      // OR
    structured: Object  // Structured data (JSON-like)
  },
  metadata: {
    fields: {
      key: value
    }
  },
  error: {
    message: "error string"
  }
}
```

In protobuf:
```protobuf
message Message {
  oneof payload {
    bytes bytes = 1;
    Value structured = 2;
  }
  StructValue metadata = 3;
  Error error = 4;
}
```

## Usage Examples

### Using the Processor

**plugin.yaml:**
```yaml
name: uppercase
summary: Convert messages to uppercase
command: ["node", "uppercase-processor.js"]
type: processor
fields: []
```

**Redpanda Connect config:**
```yaml
input:
  stdin: {}

pipeline:
  processors:
    - uppercase: {}

output:
  stdout: {}
```

**Run:**
```bash
rpk connect run \
  --rpc-plugins processor/plugin.yaml \
  config.yaml
```

### Using the Input

**plugin.yaml:**
```yaml
name: counter
summary: Generate sequential numbered messages
command: ["node", "counter-input.js"]
type: input
fields:
  - name: max_count
    type: int
    description: Maximum number of messages to generate
    default: 100
  - name: delay_ms
    type: int
    description: Delay between messages in milliseconds
    default: 1000
```

**Redpanda Connect config:**
```yaml
input:
  counter:
    max_count: 10
    delay_ms: 500

output:
  stdout: {}
```

**Run:**
```bash
rpk connect run \
  --rpc-plugins input/plugin.yaml \
  config.yaml
```

## Creating Your Own Plugin

### For a Processor

1. Copy `processor/uppercase-processor.js` to a new file
2. Modify the `processBatch` method with your logic:
```javascript
async processBatch(batch) {
  const processedMessages = batch.messages.map(protoMsg => {
    const msg = protoToMessage(protoMsg);

    // Your transformation logic here
    msg.payload = transform(msg.payload);

    return messageToProto(msg);
  });

  return [{ messages: processedMessages }];
}
```
3. Create a corresponding `plugin.yaml`
4. Test with `rpk connect run --rpc-plugins your-plugin.yaml your-config.yaml`

### For an Input

1. Copy `input/counter-input.js` to a new file
2. Modify the `readBatch` method to read from your data source:
```javascript
async readBatch() {
  // Read from your data source
  const data = await fetchFromSource();

  const message = {
    payload: data,
    metadata: { source: 'my_source' }
  };

  return {
    batch_id: generateId(),
    batch: { messages: [messageToProto(message)] }
  };
}
```
3. Implement `connect` for your connection logic
4. Create a corresponding `plugin.yaml`
5. Test with `rpk connect run --rpc-plugins your-plugin.yaml your-config.yaml`

## Troubleshooting

### "REDPANDA_CONNECT_PLUGIN_ADDRESS not set"
**Cause:** Running the plugin directly instead of through Redpanda Connect.
**Solution:** Always use `rpk connect run --rpc-plugins ...`

### "Failed to bind server" or socket errors
**Cause:** The socket file may already exist.
**Solution:** Clean up with `rm /tmp/*.sock`

### "Cannot find module"
**Cause:** Dependencies not installed.
**Solution:** Run `npm install`

### Proto loading errors
**Cause:** Proto files missing or in wrong location.
**Solution:** Verify with `ls proto/redpanda/runtime/v1alpha1/`

### Plugin loads but no output
**Cause:** No input data provided.
**Solution:** Provide input (e.g., `echo "test" | rpk connect run ...`)

### Enable Debug Logging
```bash
rpk connect run --log.level=debug \
  --rpc-plugins processor/plugin.yaml \
  examples/processor-example.yaml
```

## Advanced Topics

### Working with Structured Data

Use the `structured` field for JSON-like data:

```javascript
const message = {
  payload: {
    user: 'alice',
    action: 'login',
    timestamp: new Date().toISOString()
  },
  metadata: {
    source: 'auth_service'
  }
};
```

### Adding Configuration Fields

In `plugin.yaml`:
```yaml
fields:
  - name: api_key
    type: string
    description: API key for authentication
  - name: timeout_ms
    type: int
    description: Request timeout in milliseconds
    default: 5000
```

In your plugin:
```javascript
constructor(config) {
  this.apiKey = config.api_key;
  this.timeout = config.timeout_ms || 5000;
}
```

### Error Handling

Return errors for flow control:

```javascript
// Regular error
return {
  batches: [],
  error: { message: 'Processing failed' }
};

// Not connected (triggers reconnect)
return {
  batch: { messages: [] },
  error: {
    message: 'Connection lost',
    not_connected: {}
  }
};

// End of input (graceful termination)
return {
  batch: { messages: [] },
  error: {
    message: 'No more data',
    end_of_input: {}
  }
};
```

### Performance Optimization

1. **Batch Processing**: Process multiple messages at once
2. **Connection Pooling**: Reuse connections to external services
3. **Async Operations**: Use async/await for all I/O
4. **Proto Conversion**: Convert protos once, cache where possible
5. **Memory Management**: Be careful with large message batches

## Example Plugin Ideas

### HTTP Endpoint Input
Fetch data from a REST API endpoint periodically.

### JSON Transformer Processor
Parse and transform JSON documents with jq-like syntax.

### Database Output
Write messages to PostgreSQL, MySQL, or MongoDB.

### WebSocket Input
Read messages from a WebSocket stream in real-time.

### Filtering Processor
Drop messages based on conditions (return empty batch).

### Enrichment Processor
Add data from external sources to messages.

## Production Considerations

1. **Error Handling**: Wrap all operations in try/catch
2. **Logging**: Use proper logging libraries (winston, pino)
3. **Health Checks**: Implement connection validation
4. **Resource Cleanup**: Always close connections in Close()
5. **Performance**: Profile and optimize for your workload
6. **Packaging**: Use Docker for deployment
7. **Testing**: Write unit tests for your plugin logic
8. **Monitoring**: Add metrics for throughput and errors
9. **Security**: Validate inputs, secure credentials
10. **Documentation**: Document configuration options

## Project Structure

```
nodejs-plugin-example/
├── README.md (this file)        # Combined overview and quickstart
├── PLUGIN_SPEC.md              # Complete protocol specification
├── WORKING.md                  # Test results and commands
├── package.json                # Node.js dependencies
│
├── processor/                  # Processor example
│   ├── uppercase-processor.js  # 321 lines - working!
│   └── plugin.yaml            # Plugin configuration
│
├── input/                     # Input example
│   ├── counter-input.js       # 394 lines - working!
│   └── plugin.yaml           # Plugin configuration
│
├── examples/                  # Redpanda Connect configs
│   ├── processor-example.yaml
│   ├── input-example.yaml
│   └── combined-example.yaml
│
├── proto/                     # Protocol buffer definitions
│   └── redpanda/runtime/v1alpha1/
│       ├── processor.proto
│       ├── input.proto
│       ├── output.proto
│       └── message.proto
│
└── test-*.sh                  # Test scripts
```

## Dependencies

Installed via `npm install`:
- `@grpc/grpc-js@^1.14.0` - gRPC implementation for Node.js
- `@grpc/proto-loader@^0.7.13` - Dynamic proto loading

## Resources

### Documentation
- **PLUGIN_SPEC.md** - Complete protocol specification
- **WORKING.md** - Verified test results and commands
- **SUMMARY.md** - Quick reference guide
- **INDEX.md** - Full navigation

### Proto Definitions
- Located in `proto/redpanda/runtime/v1alpha1/`
- Source: `~/projects/redpanda/connect/proto/`

### Python SDK Reference
- Location: `~/projects/redpanda/connect/public/plugin/python/`
- Reference implementation in Python

### Official Resources
- [Redpanda Connect Plugin Docs](https://docs.redpanda.com/redpanda-connect/plugins/about/)
- [Redpanda Connect GitHub](https://github.com/redpanda-data/connect)
- [gRPC Node.js Guide](https://grpc.io/docs/languages/node/)

## Next Steps

### Immediate (Next Hour)
1. ✅ Run the test scripts
2. 📖 Examine `processor/uppercase-processor.js`
3. 📖 Read `PLUGIN_SPEC.md` for protocol details

### Short Term (This Week)
1. ✏️ Modify uppercase-processor with your own logic
2. 🏗️ Create a custom processor for your use case
3. 🧪 Test with your actual data

### Long Term (This Month)
1. 🏗️ Implement custom input for your data source
2. 🏗️ Implement custom output for your destination
3. 📊 Add monitoring and metrics
4. 🚀 Deploy to production

## Support

For questions and issues:
- Check the comprehensive documentation in this directory
- Review `PLUGIN_SPEC.md` for protocol details
- Examine the working code examples
- Enable debug logging with `--log.level=debug`

## License

These examples are provided for demonstration purposes.
Redpanda Connect is licensed under Apache 2.0.

---

**Ready to build!** 🚀 Start by running the test scripts to verify everything works.
