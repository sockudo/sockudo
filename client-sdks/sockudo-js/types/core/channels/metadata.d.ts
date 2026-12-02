import type { MessageExtras, SockudoEvent, WireSerial } from "../connection/protocol/message-types";
interface Metadata {
    user_id?: string;
    message_id?: string;
    stream_id?: string;
    serial?: WireSerial;
    extras?: MessageExtras;
    tags?: Record<string, string>;
}
export declare function envelopeMetadata(event: SockudoEvent): Metadata;
export default Metadata;
