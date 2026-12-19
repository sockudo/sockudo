# frozen_string_literal: true

require 'base64'
require 'digest/sha2'
require 'securerandom'

module Sockudo
  # LiveObjects operations for one signed channel.
  class HttpObject
    def initialize(client, channel)
      @client = client
      @route = "/channels/#{channel}/object"
    end

    def get(path: nil, object_id: nil, compact: true)
      raise ArgumentError, 'Invalid object ID' if object_id && !/\A[\w:@-]+\z/.match?(object_id)

      route = object_id ? "#{@route}/#{object_id}" : @route
      result = @client.get(route, { path: path, compact: compact.to_s }.compact)
      compact ? result : decode(result)
    end

    def publish(operations)
      batch = operations.is_a?(Array) ? operations : [operations]
      @client.post(@route, batch.map { |op| encode_operation(op) })
    end

    def generate_object_id(create)
      op = encode_operation(create)
      raise ArgumentError, 'Expected mapCreate or counterCreate' if op.key?(:mapCreate) == op.key?(:counterCreate)

      kind = op.key?(:mapCreate) ? 'map' : 'counter'
      initial = MultiJson.dump(op.fetch(:"#{kind}Create"))
      nonce = SecureRandom.urlsafe_base64(12)
      digest = Digest::SHA256.digest("#{initial}:#{nonce}")
      hash = Base64.urlsafe_encode64(digest, padding: false)
      { objectId: "#{kind}:#{hash}@#{(Time.now.to_r * 1000).to_i}", initialValue: initial, nonce: nonce }
    end

    private

    def encode_operation(operation)
      op = operation.transform_keys(&:to_sym)
      if op[:mapCreate]
        map = op[:mapCreate].transform_keys(&:to_sym)
        raise ArgumentError, 'Unsupported map semantics' unless ['lww', 0].include?(map.fetch(:semantics, 'lww'))

        map[:semantics] = 0
        map[:entries] = map[:entries].transform_values { |v| { data: encode(v[:data] || v['data']) } } if map[:entries]
        op[:mapCreate] = map
      elsif op[:mapSet]
        body = op[:mapSet].transform_keys(&:to_sym)
        op[:mapSet] = body.merge(value: encode(body.fetch(:value)))
      end
      op
    end

    def encode(value)
      data = value.transform_keys(&:to_sym)
      return { bytes: Base64.strict_encode64(data[:bytes]) } if data.key?(:bytes)
      return { json: MultiJson.dump(data[:json]) } if data.key?(:json)

      data
    end

    def decode(node)
      if node[:map]
        node[:map][:semantics] = node[:map][:semantics] == 'LWW' ? 'lww' : 'unknown'
        node[:map][:entries].each_value { |entry| decode(entry.fetch(:data)) }
      elsif node[:bytes]
        node[:bytes] = Base64.strict_decode64(node[:bytes])
      elsif node[:json]
        node[:json] = MultiJson.load(node[:json])
      end
      node
    end
  end
end
