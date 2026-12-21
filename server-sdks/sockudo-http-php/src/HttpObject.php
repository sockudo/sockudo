<?php

namespace Sockudo;

/** LiveObjects on a single channel, using the existing request signer. */
final class HttpObject
{
    private $client;
    private $base;

    public function __construct(Sockudo $client, string $channel)
    {
        $this->client = $client;
        $this->base = '/channels/' . rawurlencode($channel) . '/object';
    }

    /** Fetch a compact value or a typed graph with compact=false. */
    public function get(array $params = [])
    {
        $route = $this->base;
        if (isset($params['objectId'])) {
            if (!preg_match('/^[A-Za-z0-9_:@-]+$/D', $params['objectId'])) {
                throw new \InvalidArgumentException('Invalid object ID');
            }
            $route .= '/' . $params['objectId'];
        }
        $compact = $params['compact'] ?? true;
        $query = ['compact' => $compact ? 'true' : 'false'];
        if (isset($params['path'])) {
            $query['path'] = $params['path'];
        }
        $value = $this->client->get($route, $query);
        return $compact ? $value : self::decode($value);
    }

    /** Publish one operation or a list of operations. */
    public function publish(array $operations): object
    {
        if ($operations && !isset($operations[0])) {
            $operations = [$operations];
        }
        $body = array_map([self::class, 'encodeOperation'], $operations);
        return $this->client->post($this->base, json_encode($body, JSON_THROW_ON_ERROR));
    }

    public function generateObjectId(array $create): array
    {
        if (isset($create['mapCreate']) === isset($create['counterCreate'])) {
            throw new \InvalidArgumentException('Expected mapCreate or counterCreate');
        }
        $kind = isset($create['mapCreate']) ? 'map' : 'counter';
        $initialValue = json_encode(self::encodeOperation($create)[$kind . 'Create'], JSON_THROW_ON_ERROR);
        $nonce = base64_encode(random_bytes(12));
        $digest = hash('sha256', $initialValue . ':' . $nonce, true);
        $id = $kind . ':' . rtrim(strtr(base64_encode($digest), '+/', '-_'), '=') . '@' . (int) (microtime(true) * 1000);
        return ['objectId' => $id, 'initialValue' => $initialValue, 'nonce' => $nonce];
    }

    private static function encodeOperation(array $op): array
    {
        if (isset($op['mapCreate'])) {
            $map = $op['mapCreate'];
            if (!in_array($map['semantics'] ?? 'lww', ['lww', 0], true)) {
                throw new \InvalidArgumentException('Unsupported map semantics');
            }
            $map['semantics'] = 0;
            if (isset($map['entries'])) {
                $map['entries'] = (object) array_map(static function ($entry) {
                    return ['data' => self::encode($entry['data'])];
                }, $map['entries']);
            }
            $op['mapCreate'] = $map;
        } elseif (isset($op['mapSet'])) {
            $op['mapSet']['value'] = self::encode($op['mapSet']['value']);
        } else {
            foreach (['counterCreate', 'mapClear', 'objectDelete'] as $name) {
                if (isset($op[$name])) {
                    $op[$name] = (object) $op[$name];
                }
            }
        }
        return $op;
    }

    private static function encode(array $data): array
    {
        if (isset($data['bytes'])) {
            return ['bytes' => base64_encode($data['bytes'])];
        }
        if (isset($data['json'])) {
            return ['json' => json_encode($data['json'], JSON_THROW_ON_ERROR)];
        }
        return $data;
    }

    private static function decode(object $node): object
    {
        if (isset($node->map)) {
            $node->map->semantics = $node->map->semantics === 'LWW' ? 'lww' : 'unknown';
            foreach ($node->map->entries as $entry) {
                self::decode($entry->data);
            }
        } elseif (isset($node->bytes)) {
            $node->bytes = base64_decode($node->bytes, true);
        } elseif (isset($node->json)) {
            $node->json = json_decode($node->json, false, 512, JSON_THROW_ON_ERROR);
        }
        return $node;
    }
}
