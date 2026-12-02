<?php

declare(strict_types=1);

namespace Sockudo\Laravel\Broadcasting;

use Sockudo\Laravel\SockudoBroadcaster;

/**
 * Adds Protocol V2 publish metadata to a Laravel broadcast event.
 *
 * The metadata travels in the event payload under the reserved
 * {@see SockudoBroadcaster::PAYLOAD_KEY} key; the Sockudo broadcaster removes
 * it from the payload and sends it as publish parameters. Events that build
 * their payload with broadcastWith() must merge it in with sockudoPayload().
 *
 * Sockudo strips tags and extras before delivering to Protocol V1 clients, so
 * the same event stays safe for Pusher-compatible subscribers.
 */
trait InteractsWithSockudo
{
    /**
     * Publish parameters for the Sockudo broadcaster.
     *
     * @var array{tags?: array<string, string>, extras?: array<string, mixed>, idempotency_key?: string, message_id?: string}
     */
    public array $_sockudo = [];

    /**
     * Attach tags used by subscriber tag filters.
     *
     * @param array<string, string|int|float|bool> $tags
     */
    public function withSockudoTags(array $tags): static
    {
        $this->_sockudo['tags'] = array_merge(
            $this->_sockudo['tags'] ?? [],
            array_map(static fn($value): string => is_bool($value) ? ($value ? 'true' : 'false') : (string) $value, $tags),
        );

        return $this;
    }

    /**
     * Merge entries into the V2 extras envelope.
     *
     * @param array<string, mixed> $extras
     */
    public function withSockudoExtras(array $extras): static
    {
        $this->_sockudo['extras'] = array_replace_recursive($this->_sockudo['extras'] ?? [], $extras);

        return $this;
    }

    /**
     * Attach V2 message headers (extras.headers).
     *
     * @param array<string, string|int|float|bool> $headers
     */
    public function withSockudoHeaders(array $headers): static
    {
        if ($headers === []) {
            return $this;
        }

        return $this->withSockudoExtras(['headers' => $headers]);
    }

    /**
     * Deliver to connected subscribers only: skip history, recovery, and rewind.
     */
    public function sockudoEphemeral(bool $ephemeral = true): static
    {
        return $this->withSockudoExtras(['ephemeral' => $ephemeral]);
    }

    /**
     * Deduplicate retries of this logical operation, such as a queued job retry.
     */
    public function withSockudoIdempotencyKey(string $key): static
    {
        $this->_sockudo['idempotency_key'] = $key;

        return $this;
    }

    /**
     * Set a stable message identity for idempotent V2 creates.
     */
    public function withSockudoMessageId(string $messageId): static
    {
        $this->_sockudo['message_id'] = $messageId;

        return $this;
    }

    /**
     * Merge the Sockudo metadata into a payload returned from broadcastWith().
     *
     * @param array<string, mixed> $payload
     *
     * @return array<string, mixed>
     */
    public function sockudoPayload(array $payload): array
    {
        if ($this->_sockudo === []) {
            return $payload;
        }

        return $payload + [SockudoBroadcaster::PAYLOAD_KEY => $this->_sockudo];
    }
}
