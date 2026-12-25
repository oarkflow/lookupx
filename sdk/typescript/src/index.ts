/**
 * LookupX TypeScript client (fetch-based, Node 18+ / browsers).
 * See docs/http-api.md in the server repository for the full query DSL.
 */

export type Document = Record<string, unknown>;

export interface SortField {
  field: string;
  desc?: boolean;
  missing?: string;
  mode?: string;
  lat?: number;
  lon?: number;
}

export interface Aggregation {
  name?: string;
  field: string;
  type: "terms" | "range" | "histogram" | "date_histogram" | "stats" | "cardinality" | string;
  size?: number;
  min_doc_count?: number;
  order?: string;
  interval?: number;
  ranges?: Array<{ from?: number; to?: number; key?: string }>;
}

export interface Highlight {
  fields?: string[];
  fragment_size?: number;
  max_fragments?: number;
}

/** Wire query JSON. `type` selects the query; request options apply on search. */
export interface Query {
  type: string;
  field?: string;
  fields?: string[];
  value?: string;
  values?: string[];
  text?: string;
  query_text?: string;
  operator?: "or" | "and";
  match_type?: "best_fields" | "most_fields" | "cross_fields" | "phrase";
  boost?: number;
  field_boosts?: Record<string, number>;
  pattern?: string;
  distance?: number;
  limit_terms?: number;
  prefix_length?: number;
  auto?: boolean;
  no_transpositions?: boolean;
  slop?: number;
  ordered?: boolean;
  gte?: unknown;
  gt?: unknown;
  lte?: unknown;
  lt?: unknown;
  lat?: number;
  lon?: number;
  radius_km?: number;
  min_lat?: number;
  max_lat?: number;
  min_lon?: number;
  max_lon?: number;
  must?: Query[];
  should?: Query[];
  filter?: Query[];
  must_not?: Query[];
  min_should_match?: number;
  min_should_match_percent?: number;
  inner?: Query;
  queries?: Query[];
  positive?: Query;
  negative?: Query;
  negative_boost?: number;
  tie_breaker?: number;
  score?: number;
  modifier?: "field_value_factor" | "decay";
  factor?: number;
  origin?: number;
  scale?: number;
  doc?: Document;
  like_id?: string;
  max_terms?: number;
  vector?: number[];
  k?: number;
  metric?: string;
  params?: Record<string, unknown>;
  // Request options (search endpoints).
  limit?: number;
  offset?: number;
  verbose?: boolean;
  with_docs?: boolean;
  skip_total?: boolean;
  projection?: string[];
  sort?: SortField[];
  facets?: string[];
  facet_options?: Record<string, { size?: number; min_doc_count?: number; order?: string; missing?: boolean }>;
  aggregations?: Aggregation[];
  highlight?: Highlight;
  explain?: boolean;
  collapse_field?: string;
  rescore?: Query;
  rescore_window?: number;
  search_after?: string;
  post_filter?: Query;
  timeout_ms?: number;
}

export interface Hit {
  doc_id: number;
  score: number;
  doc?: Document;
  explanation?: string;
  highlights?: Array<Record<string, unknown>>;
}

export interface FacetBucket {
  value: string;
  count: number;
  numeric?: number;
}

export interface AggResult {
  buckets?: FacetBucket[];
  stats?: Record<string, number>;
  cardinality?: number;
}

export interface SearchResult {
  total: number;
  hits: Hit[];
  facets?: Record<string, FacetBucket[]>;
  aggregations?: Record<string, AggResult>;
  next_cursor?: string;
  next_search_after?: string;
  collapsed_total?: number;
  latency_ns?: number;
}

export interface FieldOptions {
  kind: string;
  indexed?: boolean;
  stored?: boolean;
  lowercase?: boolean;
  phrase?: boolean;
  prefix?: boolean;
  suffix?: boolean;
  ngram?: boolean;
  fuzzy?: boolean;
  lookup?: boolean;
  facetable?: boolean;
  sortable?: boolean;
  unique?: boolean;
  term_search?: boolean;
  boost?: number;
  dim?: number;
}

export interface BulkResult {
  ok: boolean;
  indexed: number;
  deleted: number;
  failed: number;
  items: Array<{ id?: string; action: string; ok: boolean; error?: string }>;
}

/** Server error model: {ok:false,status,error:{code,message,request_id}}. */
export class LookupXError extends Error {
  status: number;
  code: string;
  requestId: string;
  constructor(status: number, code: string, message: string, requestId = "") {
    super(`lookupx: ${status} ${code}: ${message} (request_id ${requestId})`);
    this.name = "LookupXError";
    this.status = status;
    this.code = code;
    this.requestId = requestId;
  }
}

export interface ClientOptions {
  baseUrl?: string;
  apiKey?: string;
  fetch?: typeof fetch;
}

export class LookupXClient {
  private baseUrl: string;
  private apiKey: string;
  private fetchFn: typeof fetch;

  constructor(options: ClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? "http://127.0.0.1:8089").replace(/\/$/, "");
    this.apiKey = options.apiKey ?? "";
    this.fetchFn = options.fetch ?? fetch;
  }

  private async request<T>(method: string, path: string, body?: unknown, contentType = "application/json"): Promise<T> {
    const headers: Record<string, string> = {};
    if (body !== undefined) headers["Content-Type"] = contentType;
    if (this.apiKey) headers["X-API-Key"] = this.apiKey;
    const resp = await this.fetchFn(this.baseUrl + path, {
      method,
      headers,
      body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body),
    });
    const text = await resp.text();
    let data: unknown = undefined;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = text;
      }
    }
    if (!resp.ok) {
      const env = data as { error?: { code?: string; message?: string; request_id?: string } } | undefined;
      throw new LookupXError(
        resp.status,
        env?.error?.code ?? "",
        env?.error?.message ?? text,
        env?.error?.request_id ?? "",
      );
    }
    return data as T;
  }

  async health(): Promise<void> {
    await this.request("GET", "/healthz");
  }

  async createIndex(id: string, fields?: Record<string, FieldOptions>, opts: { replace?: boolean; schema?: string } = {}): Promise<void> {
    const body: Record<string, unknown> = { id };
    if (opts.replace) body.replace = true;
    if (fields) body.config = { schema: { fields } };
    else if (opts.schema) body.schema = opts.schema;
    await this.request("POST", "/v1/indexes", body);
  }

  async deleteIndex(id: string): Promise<void> {
    await this.request("DELETE", `/v1/indexes/${encodeURIComponent(id)}`);
  }

  async listIndexes(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/indexes");
  }

  async indexDoc(index: string, id: string, doc: Document): Promise<void> {
    await this.request("PUT", `/v1/indexes/${encodeURIComponent(index)}/docs/${encodeURIComponent(id)}`, doc);
  }

  async getDoc(index: string, id: string): Promise<Document> {
    const out = await this.request<{ id: string; doc: Document }>(
      "GET",
      `/v1/indexes/${encodeURIComponent(index)}/docs/${encodeURIComponent(id)}`,
    );
    return out.doc;
  }

  async updateDoc(index: string, id: string, patch: Document): Promise<void> {
    await this.request("PATCH", `/v1/indexes/${encodeURIComponent(index)}/docs/${encodeURIComponent(id)}`, patch);
  }

  async deleteDoc(index: string, id: string): Promise<void> {
    await this.request("DELETE", `/v1/indexes/${encodeURIComponent(index)}/docs/${encodeURIComponent(id)}`);
  }

  async bulk(index: string, docs: Record<string, Document>): Promise<BulkResult> {
    const ndjson = Object.entries(docs)
      .map(([id, doc]) => JSON.stringify({ _id: id, doc }))
      .join("\n");
    return this.request("POST", `/v1/indexes/${encodeURIComponent(index)}/bulk`, ndjson, "application/x-ndjson");
  }

  async search(index: string, query: Query): Promise<SearchResult> {
    return this.request("POST", `/v1/indexes/${encodeURIComponent(index)}/search`, query);
  }

  async count(index: string, query: Query): Promise<number> {
    const out = await this.request<{ count: number }>("POST", `/v1/indexes/${encodeURIComponent(index)}/count`, query);
    return out.count;
  }

  async deleteByQuery(index: string, query: Query): Promise<number> {
    const out = await this.request<{ deleted: number }>(
      "POST",
      `/v1/indexes/${encodeURIComponent(index)}/delete-by-query`,
      query,
    );
    return out.deleted;
  }

  async suggest(index: string, field: string, text: string, limit = 10): Promise<Array<Record<string, unknown>>> {
    const out = await this.request<{ suggestions: Array<Record<string, unknown>> }>(
      "POST",
      `/v1/indexes/${encodeURIComponent(index)}/suggest`,
      { field, text, limit },
    );
    return out.suggestions;
  }

  async analyze(index: string, field: string, text: string): Promise<Array<Record<string, unknown>>> {
    const out = await this.request<{ tokens: Array<Record<string, unknown>> }>(
      "POST",
      `/v1/indexes/${encodeURIComponent(index)}/analyze`,
      { field, text },
    );
    return out.tokens;
  }

  async registerPercolatorQuery(index: string, queryId: string, query: Query): Promise<void> {
    await this.request(
      "PUT",
      `/v1/indexes/${encodeURIComponent(index)}/percolator/queries/${encodeURIComponent(queryId)}`,
      { query },
    );
  }

  async deletePercolatorQuery(index: string, queryId: string): Promise<void> {
    await this.request(
      "DELETE",
      `/v1/indexes/${encodeURIComponent(index)}/percolator/queries/${encodeURIComponent(queryId)}`,
    );
  }

  async percolatorMatch(index: string, doc: Document): Promise<string[]> {
    const out = await this.request<{ matches: string[] }>(
      "POST",
      `/v1/indexes/${encodeURIComponent(index)}/percolator/match`,
      { doc },
    );
    return out.matches;
  }
}
