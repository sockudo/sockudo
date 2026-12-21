import { RealtimeObject } from "./live_objects.js";
import { default as EventsDispatcher } from '../events/dispatcher';
import Sockudo from '../sockudo';
import { SockudoEvent } from '../connection/protocol/message-types';
import { ChannelAuthorizationCallback } from '../auth/options';
import { FilterNode } from './filter';
export type SubscriptionRewind = number | {
    count?: number;
    seconds?: number;
};
export interface ChannelSubscriptionOptions {
    filter?: any;
    delta?: {
        enabled?: boolean;
        algorithm?: 'fossil' | 'xdelta3';
    };
    events?: string[];
    rewind?: SubscriptionRewind;
    annotationSubscribe?: boolean;
}
export interface PublishAnnotationRequest {
    type: string;
    name?: string;
    clientId?: string;
    socketId?: string;
    count?: number;
    data?: unknown;
    encoding?: string | null;
}
export interface PublishAnnotationResponse {
    annotationSerial: string;
}
export interface DeleteAnnotationResponse {
    annotationSerial: string;
    deletedAnnotationSerial: string;
}
export interface AnnotationEventsParams {
    type?: string;
    limit?: number;
    fromSerial?: string;
    socketId?: string;
}
export interface AnnotationEvent {
    action: 'annotation.create' | 'annotation.delete';
    id?: string;
    serial: string;
    messageSerial: string;
    type: string;
    name?: string;
    clientId?: string;
    count?: number;
    data?: unknown;
    encoding?: string;
    timestamp: number;
}
export interface AnnotationEventsResponse {
    channel: string;
    messageSerial: string;
    limit: number;
    hasMore: boolean;
    nextCursor?: string | null;
    items: AnnotationEvent[];
    hasNext(): boolean;
    next(): Promise<AnnotationEventsResponse>;
}
export default class Channel extends EventsDispatcher {
    readonly object: RealtimeObject;
    name: string;
    sockudo: Sockudo;
    subscribed: boolean;
    subscriptionPending: boolean;
    subscriptionCancelled: boolean;
    subscriptionCount: null;
    tagsFilter: FilterNode | null;
    eventsFilter: string[] | null;
    rewind: SubscriptionRewind | null;
    annotationSubscribe: boolean;
    constructor(name: string, sockudo: Sockudo);
    authorize(socketId: string, callback: ChannelAuthorizationCallback): void;
    trigger(event: string, data: any): boolean;
    disconnect(): void;
    handleEvent(event: SockudoEvent): void;
    handleSubscriptionSucceededEvent(event: SockudoEvent): void;
    handleSubscriptionCountEvent(event: SockudoEvent): void;
    publishAnnotation(messageSerial: string, annotation: PublishAnnotationRequest): Promise<PublishAnnotationResponse>;
    deleteAnnotation(messageSerial: string, annotationSerial: string, socketId?: string): Promise<DeleteAnnotationResponse>;
    listAnnotations(messageSerial: string, params?: AnnotationEventsParams): Promise<AnnotationEventsResponse>;
    subscribe(): void;
    unsubscribe(): void;
    cancelSubscription(): void;
    reinstateSubscription(): void;
}
