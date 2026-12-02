<?php

declare(strict_types=1);

namespace Sockudo\Laravel;

use Illuminate\Broadcasting\Broadcasters\Broadcaster;
use Illuminate\Broadcasting\Broadcasters\UsePusherChannelConventions;
use Illuminate\Broadcasting\BroadcastException;
use Illuminate\Contracts\Support\Arrayable;
use Illuminate\Support\Arr;
use JsonException;
use Sockudo\SockudoInterface;
use Symfony\Component\HttpKernel\Exception\AccessDeniedHttpException;
use Throwable;

class SockudoBroadcaster extends Broadcaster
{
    use UsePusherChannelConventions;

    /**
     * Reserved payload key carrying Protocol V2 publish parameters, set by
     * {@see Broadcasting\InteractsWithSockudo}. It is never delivered.
     */
    public const PAYLOAD_KEY = '_sockudo';

    /**
     * Publish parameters an event may set through the reserved payload key.
     */
    private const PUBLISH_PARAMETERS = ['tags', 'extras', 'idempotency_key', 'message_id'];

    public function __construct(
        private SockudoInterface $sockudo,
        private readonly bool $allowJsonp = false,
    ) {}

    public function resolveAuthenticatedUser($request)
    {
        $user = parent::resolveAuthenticatedUser($request);

        if (!$user) {
            return null;
        }

        if ($user instanceof Arrayable) {
            $user = $user->toArray();
        }

        if (!is_array($user)) {
            throw new BroadcastException('Sockudo user authentication data must be an array.');
        }

        return $this->decodeResponse($request, $this->sockudo->authenticateUser($request->socket_id, $user));
    }

    public function auth($request)
    {
        $channelName = $this->normalizeChannelName($request->channel_name);

        if (empty($request->channel_name)
            || ($this->isGuardedChannel($request->channel_name)
                && !$this->retrieveUser($request, $channelName))) {
            throw new AccessDeniedHttpException();
        }

        return parent::verifyUserCanAccessChannel($request, $channelName);
    }

    public function validAuthenticationResponse($request, $result)
    {
        if (str_starts_with($request->channel_name, 'private')) {
            return $this->decodeResponse(
                $request,
                $this->sockudo->authorizeChannel($request->channel_name, $request->socket_id),
            );
        }

        $channelName = $this->normalizeChannelName($request->channel_name);
        $user = $this->retrieveUser($request, $channelName);
        $broadcastIdentifier = method_exists($user, 'getAuthIdentifierForBroadcasting')
            ? $user->getAuthIdentifierForBroadcasting()
            : $user->getAuthIdentifier();

        return $this->decodeResponse(
            $request,
            $this->sockudo->authorizePresenceChannel(
                $request->channel_name,
                $request->socket_id,
                (string) $broadcastIdentifier,
                $result,
            ),
        );
    }

    public function broadcast(array $channels, $event, array $payload = []): void
    {
        $socket = Arr::pull($payload, 'socket');
        $parameters = $this->publishParameters(Arr::pull($payload, self::PAYLOAD_KEY));

        if ($socket !== null) {
            $parameters['socket_id'] = $socket;
        }

        $chunks = array_chunk($this->formatChannels($channels), 100);

        try {
            foreach ($chunks as $index => $chunk) {
                $chunkParameters = $parameters;

                // One idempotency key per request: a shared key would make
                // Sockudo drop every chunk after the first as a duplicate. A
                // hash keeps each key stable across retries and within
                // Sockudo's key length limit (128 bytes by default).
                if (isset($chunkParameters['idempotency_key']) && count($chunks) > 1) {
                    $chunkParameters['idempotency_key'] = hash('sha256', $chunkParameters['idempotency_key'] . ':' . $index);
                }

                $this->sockudo->trigger($chunk, $event, $payload, $chunkParameters);
            }
        } catch (Throwable) {
            // Transport errors may contain signed URLs or response bodies. Do
            // not copy or chain them into Laravel's rendered exception.
            throw new BroadcastException('Sockudo publish failed.');
        }
    }

    /**
     * Validate the V2 publish parameters an event attached to its payload.
     *
     * @return array<string, mixed>
     */
    private function publishParameters(mixed $options): array
    {
        if ($options === null || $options === []) {
            return [];
        }

        if (!is_array($options)) {
            throw new BroadcastException('Sockudo publish options must be an array.');
        }

        $unknown = array_diff(array_keys($options), self::PUBLISH_PARAMETERS);

        if ($unknown !== []) {
            throw new BroadcastException('Unknown Sockudo publish options: ' . implode(', ', $unknown) . '.');
        }

        if (isset($options['tags'])) {
            if (!is_array($options['tags'])) {
                throw new BroadcastException('Sockudo tags must be an array of strings.');
            }

            foreach ($options['tags'] as $name => $value) {
                if (!is_string($name) || !is_string($value)) {
                    throw new BroadcastException('Sockudo tags must map string names to string values.');
                }
            }
        }

        if (isset($options['extras'])) {
            if (!is_array($options['extras'])) {
                throw new BroadcastException('Sockudo extras must be an array.');
            }

            // Sockudo reads headers as a map; an empty PHP array would encode as a JSON list.
            if (($options['extras']['headers'] ?? null) === []) {
                unset($options['extras']['headers']);
            }
        }

        foreach (['idempotency_key', 'message_id'] as $key) {
            if (isset($options[$key]) && (!is_string($options[$key]) || $options[$key] === '')) {
                throw new BroadcastException("Sockudo {$key} must be a non-empty string.");
            }
        }

        return array_filter($options, static fn($value): bool => $value !== null && $value !== []);
    }

    public function getSockudo(): SockudoInterface
    {
        return $this->sockudo;
    }

    public function setSockudo(SockudoInterface $sockudo): void
    {
        $this->sockudo = $sockudo;
    }

    /**
     * @return array<string, mixed>|mixed
     */
    private function decodeResponse($request, string $response): mixed
    {
        try {
            $decoded = json_decode($response, true, flags: JSON_THROW_ON_ERROR);
        } catch (JsonException $error) {
            throw new BroadcastException('Sockudo returned an invalid authentication response.', previous: $error);
        }

        if (!$request->input('callback', false) || !$this->allowJsonp) {
            return $decoded;
        }

        return response()->json($decoded)->withCallback($request->callback);
    }
}
