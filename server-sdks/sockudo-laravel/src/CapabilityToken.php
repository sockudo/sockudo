<?php

declare(strict_types=1);

namespace Sockudo\Laravel;

use InvalidArgumentException;
use JsonException;

/**
 * Issues Protocol V2 capability tokens: HS256 JWTs signed with the app secret
 * that list which channels a connection may use and for which operations.
 */
final class CapabilityToken
{
    public const MAX_TTL_SECONDS = 86_400;

    public const MAX_PATTERNS = 100;

    public const MAX_IDENTIFIER_BYTES = 128;

    public const MAX_TOKEN_BYTES = 8 * 1024;

    /**
     * Sockudo requires the client ID (`x-sockudo-client-id`, 1 to 128 bytes): it is
     * the verified identity used for presence and user-limited channels.
     *
     * @param array<string, list<string>> $capability Channel pattern => operations
     *
     * @return array{token: string, expires_at: int, jti: string}
     */
    public static function issue(
        string $appKey,
        string $appSecret,
        array $capability,
        string $clientId,
        int $ttl = 3600,
        ?string $jti = null,
        ?int $now = null,
    ): array {
        if ($appKey === '' || $appSecret === '') {
            throw new InvalidArgumentException('A capability token needs the app key and secret.');
        }

        if ($ttl < 1 || $ttl > self::MAX_TTL_SECONDS) {
            throw new InvalidArgumentException('Capability token TTL must be between 1 and 86400 seconds.');
        }

        self::validateCapability($capability);

        self::validateIdentifier('client id', $clientId);

        $jti ??= bin2hex(random_bytes(16));
        self::validateIdentifier('jti', $jti);

        $now ??= time();
        $claims = [
            'x-sockudo-capability' => $capability,
            'iat' => $now,
            'exp' => $now + $ttl,
            'jti' => $jti,
            'x-sockudo-client-id' => $clientId,
        ];

        $segments = [
            self::base64Url(self::json(['alg' => 'HS256', 'typ' => 'JWT', 'kid' => $appKey])),
            self::base64Url(self::json($claims)),
        ];
        $segments[] = self::base64Url(hash_hmac('sha256', implode('.', $segments), $appSecret, true));
        $token = implode('.', $segments);

        if (strlen($token) > self::MAX_TOKEN_BYTES) {
            throw new InvalidArgumentException('Capability token is larger than 8 KiB; grant fewer channel patterns.');
        }

        return ['token' => $token, 'expires_at' => $now + $ttl, 'jti' => $jti];
    }

    /**
     * @param array<mixed> $capability
     */
    private static function validateCapability(array $capability): void
    {
        if ($capability === []) {
            throw new InvalidArgumentException('A capability token must grant at least one channel pattern.');
        }

        if (count($capability) > self::MAX_PATTERNS) {
            throw new InvalidArgumentException('A capability token may grant at most 100 channel patterns.');
        }

        foreach ($capability as $pattern => $operations) {
            if (!is_string($pattern) || $pattern === '') {
                throw new InvalidArgumentException('Capability channel patterns must be non-empty strings.');
            }

            if (!is_array($operations) || $operations === [] || !array_is_list($operations)) {
                throw new InvalidArgumentException("Capability pattern [{$pattern}] must list its operations.");
            }

            foreach ($operations as $operation) {
                if (!is_string($operation) || $operation === '') {
                    throw new InvalidArgumentException("Capability pattern [{$pattern}] has an invalid operation.");
                }
            }
        }
    }

    private static function validateIdentifier(string $label, string $value): void
    {
        $length = strlen($value);

        if ($length < 1 || $length > self::MAX_IDENTIFIER_BYTES) {
            throw new InvalidArgumentException("Capability token {$label} must be 1 to 128 bytes.");
        }
    }

    private static function json(mixed $value): string
    {
        try {
            return json_encode($value, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
        } catch (JsonException $error) {
            throw new InvalidArgumentException('Capability token claims could not be encoded.', previous: $error);
        }
    }

    private static function base64Url(string $value): string
    {
        return rtrim(strtr(base64_encode($value), '+/', '-_'), '=');
    }
}
