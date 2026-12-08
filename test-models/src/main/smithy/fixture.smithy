$version: "2"

namespace com.dwolla.smithy4s.aws.streaming.fixture

use aws.api#service
use aws.auth#sigv4
use aws.protocols#awsJson1_0
use aws.protocols#restJson1

/// A small restJson1 service with event-stream outputs and inputs, for exercising the client.
@restJson1
@sigv4(name: "fixture")
@service(sdkId: "Fixture", endpointPrefix: "fixture")
service FixtureService {
    version: "2026-01-01"
    operations: [StreamThings, GetThing, DownloadThing, UploadThings]
}

@http(method: "POST", uri: "/things/{thingId}", code: 200)
operation StreamThings {
    input: StreamThingsInput
    output: StreamThingsOutput
    errors: [NotFound]
}

@http(method: "GET", uri: "/things/{thingId}", code: 200)
@readonly
operation GetThing {
    input: GetThingInput
    output: GetThingOutput
    errors: [NotFound]
}

@http(method: "GET", uri: "/things/{thingId}/content", code: 200)
@readonly
operation DownloadThing {
    input: GetThingInput
    output: DownloadThingOutput
    errors: [NotFound]
}

@http(method: "POST", uri: "/things", code: 200)
operation UploadThings {
    input: UploadThingsInput
    output: UploadThingsOutput
}

structure StreamThingsInput {
    @httpLabel
    @required
    thingId: String

    @httpHeader("x-fixture-mode")
    mode: String

    note: String
}

structure StreamThingsOutput {
    @httpHeader("x-request-id")
    requestId: String

    @httpPayload
    @required
    events: ThingEvents
}

structure GetThingInput {
    @httpLabel
    @required
    thingId: String
}

structure GetThingOutput {
    name: String
}

structure DownloadThingOutput {
    @httpPayload
    @required
    content: ThingContent
}

@streaming
blob ThingContent

structure UploadThingsInput {
    @httpPayload
    @required
    events: ThingEvents
}

structure UploadThingsOutput {
    count: Integer
}

@streaming
union ThingEvents {
    thingCreated: ThingCreated
    thingDeleted: ThingDeleted
    slowDown: SlowDown
}

structure ThingCreated {
    id: String
    size: Integer
}

structure ThingDeleted {
    id: String
}

@error("server")
structure SlowDown {
    message: String
}

@error("client")
@httpError(404)
structure NotFound {
    message: String
}

/// Uses features the streaming client must reject rather than silently mishandle.
@restJson1
@sigv4(name: "fixture")
@service(sdkId: "UnsupportedFeatures", endpointPrefix: "unsupported")
service UnsupportedFeaturesService {
    version: "2026-01-01"
    operations: [StreamWithListHeader, StreamWithEventHeader, StreamWithEventPayload]
}

@http(method: "POST", uri: "/list-header", code: 200)
operation StreamWithListHeader {
    input: ListHeaderInput
    output: ListHeaderOutput
}

@http(method: "POST", uri: "/event-header", code: 200)
operation StreamWithEventHeader {
    input: EventHeaderInput
    output: EventHeaderOutput
}

structure ListHeaderInput {
    @httpHeader("x-fixture-tags")
    tags: TagList
}

list TagList {
    member: String
}

structure ListHeaderOutput {
    @httpPayload
    @required
    events: ThingEvents
}

structure EventHeaderInput {
    note: String
}

structure EventHeaderOutput {
    @httpPayload
    @required
    events: HeaderedEvents
}

@streaming
union HeaderedEvents {
    headered: HeaderedEvent
}

structure HeaderedEvent {
    @eventHeader
    kind: String

    @eventPayload
    body: Blob
}

@http(method: "POST", uri: "/event-payload", code: 200)
operation StreamWithEventPayload {
    input: EventPayloadInput
    output: EventPayloadOutput
}

structure EventPayloadInput {
    note: String
}

structure EventPayloadOutput {
    @httpPayload
    @required
    events: PayloadEvents
}

@streaming
union PayloadEvents {
    payloaded: PayloadedEvent
}

structure PayloadedEvent {
    @eventPayload
    body: Blob
}

/// A service over a protocol other than restJson1, which the streaming client must reject.
@awsJson1_0
@sigv4(name: "fixture")
@service(sdkId: "JsonFixture", endpointPrefix: "jsonfixture")
service JsonFixtureService {
    version: "2026-01-01"
    operations: [PingJson]
}

operation PingJson {
    input: Unit
    output: Unit
}

/// A restJson1 service without the sigv4 trait, which the streaming client must reject.
@restJson1
@service(sdkId: "UnsignedFixture", endpointPrefix: "unsignedfixture")
service UnsignedFixtureService {
    version: "2026-01-01"
    operations: [PingUnsigned]
}

@http(method: "GET", uri: "/ping", code: 200)
@readonly
operation PingUnsigned {
    input: Unit
    output: Unit
}
