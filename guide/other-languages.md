# Writing from Other Languages

---

## 0. Who this page is for

Your service is not written in Java, and you want it to publish events through Tandem. Only the write
needs code of yours: the relay runs as a [prebuilt container](relay-image.md), and the Admin API is
HTTP. The write is one `INSERT` into `tandem_outbox`, in the same transaction as your business change.

!!! question "The question this page answers"
    **How do I write an event that the relay publishes correctly, without Tandem's Java library?**

The one part that needs care is the `bucket` column, a number you compute from the aggregate id (§3).
The rest is plain SQL.

---

## 1. What you need first

1. The Tandem schema in your database ([Getting Started](getting-started.md#4-step-2-create-the-schema)).
2. The relay running against that database ([The Relay Image](relay-image.md)). It publishes to Kafka.
3. The bucket count the relay uses: **256** unless you configured another one. The relay records it in
   the database at its first start:

```sql
SELECT value FROM tandem_meta WHERE key = 'bucket_count';
```

Read this value when your service starts, and stop if it differs from the one your code uses. If there is
no row yet, start the relay once. With the wrong count your events go to the wrong bucket: they can stay
unpublished, or be published out of order ([The bucket count](reliability.md#4-the-bucket-count)).

---

## 2. The INSERT

```sql
INSERT INTO tandem_outbox
    (aggregate_id, aggregate_type, type, bucket, seq, payload, headers, correlation_id)
VALUES
    ($1, $2, $3, $4, $5, CAST($6 AS jsonb), CAST($7 AS jsonb), $8);
```

Run it on the connection that holds your open transaction, then commit once for both changes. On a
connection in autocommit the event and the business change are saved separately, and one can be lost.

| Column | What to put in it |
|---|---|
| `aggregate_id` | The id of the thing the event is about, such as the order id. Events with the same id are published in order. Not blank, at most 255 characters. |
| `aggregate_type` | Its kind, such as `Order`. It decides the topic: `Order` goes to `order-topic` by default. Not blank, at most 255 characters. |
| `type` | The name of the event, such as `OrderPlaced`, or `NULL` to use `aggregate_type`. At most 255 characters. |
| `bucket` | The number computed in §3. |
| `seq` | `NULL`, unless your aggregate already numbers its events and your consumers read the number ([how to choose](adoption.md#32-where-seq-comes-from-and-whether-you-need-tandems-lock)). |
| `payload` | The event, as JSON text in UTF-8. |
| `headers` | A JSON object whose values are all strings, `{}` when you have none. |
| `correlation_id` | The first 255 characters of the `correlation-id` header, or `NULL` without one. The Admin API searches by it. |

Always name the columns, and set no others: `id`, `status` and the rest belong to the database and to the
relay.

---

## 3. The bucket

The relay shares the work by bucket, so every event of an aggregate must carry the same bucket, computed
the same way by every service that writes it. The rule:

1. take the **UTF-8 bytes** of the aggregate id;
2. compute their **FNV-1a hash on 64 bits**;
3. read the hash as a **signed** 64-bit integer;
4. take the remainder of its division by the bucket count, adding the count if the remainder is negative.

```text
hash = 0xcbf29ce484222325
for each byte of UTF-8(aggregate_id):
    hash = hash XOR byte
    hash = (hash * 0x100000001b3) mod 2^64

if hash >= 2^63:  hash = hash - 2^64          # the signed reading
bucket = hash mod bucket_count                # always from 0 to bucket_count - 1
```

!!! warning "The signed reading is the step that is easy to miss"
    With 256 buckets, or any power of two, skipping step 3 gives the same result, so the mistake does not
    show. With any other count it sends events to the wrong bucket. Check your code with the values of
    §3.2, including those that are not for 256.

### 3.1 The code

=== "TypeScript"

    ```typescript
    function bucketFor(aggregateId: string, bucketCount: number): number {
      let hash = 0xcbf29ce484222325n;
      for (const byte of new TextEncoder().encode(aggregateId)) {
        hash = BigInt.asUintN(64, (hash ^ BigInt(byte)) * 0x100000001b3n);
      }
      const count = BigInt(bucketCount);
      const remainder = BigInt.asIntN(64, hash) % count;
      return Number(remainder < 0n ? remainder + count : remainder);
    }
    ```

    `bigint` is required: a `number` cannot hold 64 bits. Set `target` to `ES2020` or later. Without the
    types, the same code is JavaScript.

=== "Rust"

    ```rust
    fn bucket_for(aggregate_id: &str, bucket_count: i16) -> i16 {
        let mut hash: u64 = 0xcbf29ce484222325;
        for byte in aggregate_id.bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
        }
        (hash as i64).rem_euclid(i64::from(bucket_count)) as i16
    }
    ```

    `rem_euclid`, not `%`, which can return a negative number.

=== "Ruby"

    ```ruby
    def bucket_for(aggregate_id, bucket_count)
      hash = 0xcbf29ce484222325
      aggregate_id.encode("UTF-8").each_byte do |byte|
        hash = ((hash ^ byte) * 0x100000001b3) & 0xffffffffffffffff
      end
      hash -= 1 << 64 if hash >= 1 << 63
      hash % bucket_count
    end
    ```

    Ruby's `%` never returns a negative number when the divisor is positive.

=== "Elixir"

    ```elixir
    def bucket_for(aggregate_id, bucket_count) do
      hash =
        for <<byte <- aggregate_id>>, reduce: 0xCBF29CE484222325 do
          hash -> rem(Bitwise.bxor(hash, byte) * 0x100000001B3, 0x10000000000000000)
        end

      <<signed::signed-64>> = <<hash::64>>
      Integer.mod(signed, bucket_count)
    end
    ```

    Put it in a module of yours. `Integer.mod`, not `rem`, which can return a negative number.

A library that computes FNV-1a on 64 bits is fine too. Check that it is the **1a** variant and that it
hashes the UTF-8 bytes, then apply steps 3 and 4 yourself.

### 3.2 Check your code

Your function must return exactly these values:

| Aggregate id | 256 buckets | 100 buckets | 1000 buckets | 32767 buckets |
|---|---|---|---|---|
| `order-7` | 59 | 43 | 443 | 10583 |
| `order-42` | 212 | 4 | 4 | 14994 |
| `customer/8f3a` | 80 | 84 | 984 | 32359 |
| `6f1c2b9e-4d0a-4e7b-9a55-0c1d2e3f4a5b` | 172 | 24 | 124 | 1098 |
| `città-7` | 142 | 46 | 646 | 1427 |
| `注文-1` | 185 | 5 | 105 | 1257 |
| `😀-1` | 234 | 30 | 130 | 4983 |

Put them in a test of your service. More cases, in JSON, are in
[bucket.json](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/schema/write-side/bucket.json).
A bucket is stored with its event and never recomputed, so a change
in this function later would split an aggregate between two buckets.

---

## 4. A complete example

An order and its event, saved together. The statements are the ones your code runs through its own
driver, with parameters in place of the values:

```sql
BEGIN;

-- The business change.
INSERT INTO orders (id, total) VALUES ('order-7', 10);

-- The event, in the same transaction. 59 is the bucket of 'order-7' with 256 buckets.
INSERT INTO tandem_outbox
    (aggregate_id, aggregate_type, type, bucket, seq, payload, headers, correlation_id)
VALUES
    ('order-7', 'Order', 'OrderPlaced', 59, NULL,
     CAST('{"orderId": "order-7", "total": 10}' AS jsonb),
     CAST('{"correlation-id": "req-81f2"}' AS jsonb),
     'req-81f2');

COMMIT;
```

In your code:

- compute the bucket with the function of §3, never by hand;
- build `payload` and `headers` with your language's JSON library, not by joining strings;
- refuse a blank `aggregate_id` or `aggregate_type` before the `INSERT`: the database does not;
- if any statement fails, roll back the whole transaction.

To check it, commit an order and read `order-topic`: the event arrives with the order id as its key
([Consuming Events](consuming-events.md)). If it does not, see
[Troubleshooting](troubleshooting.md).

---

## 5. What can go wrong

| Mistake | What happens |
|---|---|
| The bucket is computed differently, or with another count | The event can stay unpublished, or be published out of order. Nothing reports an error |
| The `INSERT` runs outside the transaction of the business change | One of the two can be saved without the other |
| The payload is not JSON | PostgreSQL refuses the `INSERT` (`22P02`), and your transaction fails with it |
| The same `aggregate_id` and `seq` twice | PostgreSQL refuses the `INSERT` (`23505`). It never happens with `seq` at `NULL` |
| A `dataschema` header that is not a valid URI | The relay can never publish the event, and the later ones of its aggregate wait behind it. Leave the header out if you do not use it |

---

## 6. Optional steps

### 6.1 Two transactions writing the same aggregate at once

Order is guaranteed when transactions that write the same aggregate run one after the other. An `UPDATE`
of the aggregate's own row before the `INSERT` is enough. If your code has no such row, take a lock in the
same transaction, before the `INSERT`:

```sql
SELECT pg_advisory_xact_lock(hashtext($1));   -- $1 is the aggregate id
```

It is the lock Tandem's Java library takes, so a Java service and yours wait for each other. It is
released at commit or rollback.

Lock one aggregate per transaction when you can. If you need several, take all the locks first, always in
the same order, or two transactions can block each other. The Java library sorts the ids by UTF-16 code
units; for ids made of ASCII characters any plain byte order is the same.

### 6.2 Faster publication

The relay finds new events by polling. If its wakeup is on ([The Relay Image](relay-image.md)), signal it
after the `INSERT`, in the same transaction, with the bucket you wrote:

```sql
SELECT pg_notify('tandem_wakeup', CAST($1 AS text));   -- $1 is the bucket
```

Without the signal the event is published all the same, at the next poll.

---

## 7. The full contract

This page covers what most services need. The complete rules (the exact limits, the reserved headers, the
accepted `dataschema` values) are in the
[write contract](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/docs/write-side-sdks/HLD-write-side-sdks.md#4-the-write-contract).
