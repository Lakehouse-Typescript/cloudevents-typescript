/** Integer extensions are signed 32-bit. Use strings for wider identifiers. */
export type Extension = string | number | boolean | Uint8Array
export type ExtensionType =
  'string' | 'integer' | 'boolean' | 'binary' | 'uri' | 'uri-reference' | 'timestamp'
export type ExtensionTypes = Readonly<Record<string, ExtensionType>>
export interface EventInput<T = unknown, Type extends string = string> {
  readonly specversion?: '1.0'
  readonly id: string
  readonly source: string
  readonly type: Type
  readonly time?: string
  readonly subject?: string
  readonly dataschema?: string
  readonly datacontenttype?: string
  readonly extensions?: Readonly<Record<string, Extension>>
  readonly data?: T
}
export interface CloudEvent<T = unknown, Type extends string = string> extends EventInput<T, Type> {
  readonly specversion: '1.0'
}

export class CloudEventError extends TypeError {
  constructor(
    readonly attribute: string,
    detail: string,
  ) {
    super(attribute + ' ' + detail)
    this.name = 'CloudEventError'
  }
}

export function check(test: unknown, attribute: string, detail: string): asserts test {
  if (!test) throw new CloudEventError(attribute, detail)
}

export const standard = new Set([
  'specversion',
  'id',
  'source',
  'type',
  'time',
  'subject',
  'dataschema',
  'datacontenttype',
])
export function record(v: unknown): v is Record<string, unknown> {
  return !!v && typeof v === 'object' && !Array.isArray(v) && !(v instanceof Uint8Array)
}

function validateText(name: string, v: unknown, allowEmpty = false): asserts v is string {
  check(typeof v === 'string' && (allowEmpty || v.length > 0), name, 'requires text')
  check(
    !/[\u0000-\u001f\u007f-\u009f\ud800-\udfff\ufdd0-\ufdef]/u.test(v),
    name,
    'contains an invalid character',
  )
  for (const ch of v) check((ch.codePointAt(0)! & 0xffff) < 0xfffe, name, 'contains a noncharacter')
}

function uri(name: string, value: string, absolute: boolean) {
  check(
    !/[^a-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]/i.test(value) &&
      !/%(?![a-f\d]{2})/i.test(value) &&
      !/#.*#/.test(value),
    name,
    'requires a URI reference',
  )
  if (absolute)
    check(/^[a-z][a-z0-9+.-]*:/i.test(value) && !value.includes('#'), name, 'requires an absolute URI')
  else if (value.split(/[/?#]/, 1)[0]!.includes(':'))
    check(/^[a-z][a-z0-9+.-]*:/i.test(value), name, 'has an invalid scheme')
  check(URL.canParse(value, 'https://events.invalid/'), name, 'requires a valid URI reference')
}

function timestamp(name: string, value: string) {
  const p =
    /^(\d{4})-(\d\d)-(\d\d)[Tt]([01]\d|2[0-3]):([0-5]\d):([0-5]\d|60)(?:\.\d+)?(?:[Zz]|([+-])([01]\d|2[0-3]):([0-5]\d))$/.exec(
      value,
    )
  check(p, name, 'requires an RFC 3339 timestamp')
  const y = Number(p[1]),
    m = Number(p[2]),
    d = Number(p[3])
  const leap = y % 4 === 0 && (y % 100 !== 0 || y % 400 === 0)
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
  check(m >= 1 && m <= 12 && d >= 1 && d <= days[m - 1]!, name, 'has an invalid calendar date')
  if (p[6] === '60') {
    const offset = (p[7] === '-' ? -1 : 1) * (Number(p[8] ?? 0) * 60 + Number(p[9] ?? 0))
    check(
      (Number(p[4]) * 60 + Number(p[5]) - offset + 1440) % 1440 === 1439,
      name,
      'has an invalid leap second',
    )
  }
}

export function isJson(mime: string | undefined) {
  return !mime || /\/(?:[^;]+\+)?json$/i.test(mime.split(';', 1)[0]!.trim())
}

// A parameter may contain a quoted semicolon, so splitting on ";" loses its boundary.
const token = "[!#$%&'*+.^_`|~0-9A-Za-z-]+"
const pattern = new RegExp(
  '^' + token + '/' + token + '(?: *; *' + token + '=(?:' + token + '|"(?:[^"\\\\]|\\\\.)*"))*$',
)
function mediaType(value: string) {
  check(pattern.test(value), 'datacontenttype', 'requires a media type')
}

export function extension(name: string, value: unknown, type?: ExtensionType): Extension {
  check(
    /^[a-z0-9]+$/.test(name) && !standard.has(name) && name !== 'data',
    name,
    'is not an extension name',
  )
  if (type === 'boolean') check(typeof value === 'boolean', name, 'requires a boolean')
  if (type === 'integer') check(typeof value === 'number', name, 'requires an integer')
  if (type === 'binary') check(value instanceof Uint8Array, name, 'requires bytes')
  if (type && !['boolean', 'integer', 'binary'].includes(type)) {
    validateText(name, value, true)
    if (type === 'uri' || type === 'uri-reference') uri(name, value, type === 'uri')
    if (type === 'timestamp') timestamp(name, value)
  }
  if (typeof value === 'number') {
    check(
      Number.isInteger(value) && value >= -2147483648 && value <= 2147483647,
      name,
      'requires a signed 32-bit integer',
    )
  } else if (typeof value !== 'boolean' && !(value instanceof Uint8Array)) {
    validateText(name, value, true)
  }
  return value
}

/** Construct a normalized envelope. Binary data keeps its original bytes. */
export function cloudEvent<T, Type extends string = string>(
  input: EventInput<T, Type> & { readonly data: T },
): undefined extends T ? CloudEvent<T, Type> : CloudEvent<T, Type> & { readonly data: T }
export function cloudEvent<T = unknown, Type extends string = string>(
  input: EventInput<T, Type>,
): CloudEvent<T, Type>
export function cloudEvent<T = unknown>(input: EventInput<T>): CloudEvent<T> {
  check(record(input), 'event', 'requires an object')
  for (const k of Object.keys(input)) {
    check(standard.has(k) || k === 'extensions' || k === 'data', k, 'belongs in extensions')
  }
  check(input.specversion === undefined || input.specversion === '1.0', 'specversion', 'must be 1.0')
  const { id, source, type, subject, dataschema, time, data } = input
  validateText('id', id)
  validateText('source', source)
  uri('source', source, false)
  validateText('type', type)
  if (subject !== undefined) validateText('subject', subject)
  if (dataschema !== undefined) {
    validateText('dataschema', dataschema)
    uri('dataschema', dataschema, true)
  }
  if (time !== undefined) {
    validateText('time', time)
    timestamp('time', time)
  }
  const datacontenttype =
    input.datacontenttype === undefined && data !== undefined
      ? data instanceof Uint8Array
        ? 'application/octet-stream'
        : 'application/json'
      : input.datacontenttype
  if (datacontenttype !== undefined) {
    validateText('datacontenttype', datacontenttype)
    mediaType(datacontenttype)
    if (!isJson(datacontenttype))
      check(
        data === undefined || data instanceof Uint8Array || typeof data === 'string',
        'data',
        'requires text or bytes for this media type',
      )
  }
  const extensions: Record<string, Extension> = {}
  if (input.extensions !== undefined) {
    check(record(input.extensions), 'extensions', 'requires an object')
    for (const [name, value] of Object.entries(input.extensions))
      extensions[name] = extension(name, value)
  }
  return {
    specversion: '1.0',
    id,
    source,
    type,
    ...(subject !== undefined && { subject }),
    ...(time !== undefined && { time }),
    ...(dataschema !== undefined && { dataschema }),
    ...(datacontenttype !== undefined && { datacontenttype }),
    ...(Object.keys(extensions).length > 0 && { extensions }),
    ...(data !== undefined && { data }),
  }
}

export function isCloudEventError(error: unknown): error is CloudEventError {
  return error instanceof CloudEventError
}
