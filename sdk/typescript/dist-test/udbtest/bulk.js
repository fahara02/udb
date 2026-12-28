"use strict";
// The broker's BulkUpsert rules the fake applies before it writes a batch: the batch
// size and id, one row shape per batch, one row per key, and the key tuples whose
// digest the response and the batch's change event carry.
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.BULK_MAX_ROWS = void 0;
exports.checkBatchSize = checkBatchSize;
exports.batchIdOf = batchIdOf;
exports.conflictColumns = conflictColumns;
exports.checkRowShapes = checkRowShapes;
exports.keyToken = keyToken;
exports.keyTuple = keyTuple;
exports.batchKeys = batchKeys;
exports.keysSha256 = keysSha256;
const node_crypto_1 = require("node:crypto");
const grpc = __importStar(require("@grpc/grpc-js"));
const recordCodec_1 = require("../recordCodec");
const refusal_1 = require("./refusal");
const codes = grpc.status;
/** The most rows one BulkUpsert batch may carry. */
exports.BULK_MAX_ROWS = 10_000;
const BATCH_ID_MAX = 128;
const KEY_SEPARATOR = "\u001f";
function invalid(reason, message, field) {
    return (0, refusal_1.refuse)(codes.INVALID_ARGUMENT, reason, message, {
        ...(reason ? { reason } : {}),
        kind: "ERROR_KIND_VALIDATION",
        field_violations: [{ field, description: message }],
    });
}
/** Refuse an empty batch or one over {@link BULK_MAX_ROWS} rows. */
function checkBatchSize(rows) {
    if (rows === 0)
        throw invalid("", "a bulk upsert needs at least one row in records_json", "records_json");
    if (rows > exports.BULK_MAX_ROWS) {
        throw invalid("UDB_BULK_BATCH_TOO_LARGE", `a bulk upsert batch carries at most ${exports.BULK_MAX_ROWS} rows, got ${rows}`, "records_json");
    }
}
/** The batch id to use: the caller's, checked, or a fresh UUID when empty. */
function batchIdOf(given) {
    const id = String(given ?? "");
    if (id === "")
        return (0, node_crypto_1.randomUUID)();
    if ([...id].length > BATCH_ID_MAX || /[\s\p{Cc}]/u.test(id)) {
        throw invalid("", `batch_id must be at most ${BATCH_ID_MAX} characters with no whitespace or control characters`, "batch_id");
    }
    return id;
}
/** The conflict-key columns: the request's conflict_fields resolved to field names,
 *  else the primary key. */
function conflictColumns(entity, fields) {
    if (fields.length === 0)
        return [...entity.primaryKey];
    return fields.map((field) => entity.aliases.get(field.trim().toLowerCase()) ?? field);
}
/** A row's properties under their field names (an unknown property keeps its name). */
function canonical(entity, row) {
    const out = new Map();
    for (const [name, value] of Object.entries(row))
        out.set(entity.aliases.get(name.toLowerCase()) ?? name, value);
    return out;
}
/** Refuse a batch whose rows do not all carry the fields of the first row. */
function checkRowShapes(entity, rows) {
    const first = [...canonical(entity, rows[0]).keys()].sort();
    for (let index = 1; index < rows.length; index += 1) {
        const fields = [...canonical(entity, rows[index]).keys()].sort();
        if (fields.length !== first.length || fields.some((field, at) => field !== first[at])) {
            throw invalid("UDB_BULK_ROW_SHAPE_MISMATCH", `row ${index} carries fields [${fields.join(", ")}] but row 0 carries [${first.join(", ")}]; every row of a batch must carry the same fields`, `records_json[${index}]`);
        }
    }
}
/** One key value as a token: `s:` string, `i:` integer, `f:` other number,
 *  `b:` bool, `z:` null, `j:` any other JSON (canonical). */
function keyToken(value) {
    if (value === null || value === undefined)
        return "z:";
    if (typeof value === "string")
        return `s:${value}`;
    if (typeof value === "boolean")
        return `b:${value ? "true" : "false"}`;
    if (typeof value === "bigint")
        return `i:${value.toString()}`;
    if (typeof value === "number")
        return Number.isInteger(value) ? `i:${value}` : `f:${value}`;
    if (value instanceof recordCodec_1.RawJson) {
        const text = value.text.trim();
        if (/^-?\d+$/.test(text))
            return `i:${text}`;
        if (/^-?\d/.test(text))
            return `f:${text}`;
        return `j:${(0, recordCodec_1.recordToJson)(value)}`;
    }
    return `j:${(0, recordCodec_1.recordToJson)(value)}`;
}
/** A row's key tuple: its conflict-key values as tokens joined by U+001F. */
function keyTuple(entity, columns, row) {
    const values = canonical(entity, row);
    return columns.map((column) => keyToken(values.get(column))).join(KEY_SEPARATOR);
}
/** The key tuples of a batch, refusing two rows with the same key. */
function batchKeys(entity, columns, rows) {
    const seen = new Map();
    return rows.map((row, index) => {
        const tuple = keyTuple(entity, columns, row);
        const earlier = seen.get(tuple);
        if (earlier !== undefined) {
            throw invalid("UDB_BULK_DUPLICATE_KEY", `row ${index} has the same key (${columns.join(", ")}) as row ${earlier}; a batch writes each key once`, `records_json[${index}]`);
        }
        seen.set(tuple, index);
        return tuple;
    });
}
/** Lowercase hex SHA-256 of the key tuples joined by "\n", in request order. */
function keysSha256(tuples) {
    return (0, node_crypto_1.createHash)("sha256").update(tuples.join("\n"), "utf8").digest("hex");
}
