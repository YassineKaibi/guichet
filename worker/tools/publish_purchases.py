"""Publish purchase messages as a gateway would, and count the outcomes (D-096).

A throwaway helper to show the WP-03 Done line on the development services. It
is not the simulator (WP-05) and is not part of the worker wheel.

    GUICHET_AMQP_URL=amqp://guichet:guichet@127.0.0.1:5672/ \\
        uv run python worker/tools/publish_purchases.py --count 150
    ... publish_purchases.py --count 150 --interval 0.05   # over about 8 s
    ... publish_purchases.py --duplicate     # one order id published twice

Each message is persistent and confirmed by the broker, carries the order id as
``message_id`` and ``correlation_id``, and names this helper's own reply queue
in ``reply_to`` (docs/contract.md). The helper then waits for the outcomes and
prints how many came back, by result.
"""

import argparse
import asyncio
import os
import socket
import sys
from collections import Counter
from uuid import UUID, uuid4

import aio_pika
import aio_pika.abc
from guichet_common.messages import CONTENT_TYPE, OutcomeMessage, PurchaseMessage
from guichet_common.queues import (
    PURCHASE_QUEUE,
    PURCHASE_QUEUE_DURABLE,
    REPLY_QUEUE_EXCLUSIVE,
    purchase_queue_arguments,
    reply_queue_name,
)


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--count", type=int, help="publish COUNT distinct order ids")
    group.add_argument(
        "--duplicate", action="store_true", help="publish one order id twice"
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=0.0,
        help="seconds between two publishes, to leave time to kill a worker",
    )
    parser.add_argument(
        "--quiet-seconds",
        type=float,
        default=30.0,
        help="stop waiting after this long without an outcome (default 30)",
    )
    return parser.parse_args()


async def _publish(
    channel: aio_pika.abc.AbstractChannel, order_id: UUID, reply_to: str
) -> None:
    message = aio_pika.Message(
        body=PurchaseMessage(order_id=order_id).to_json().encode(),
        content_type=CONTENT_TYPE,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=str(order_id),
        correlation_id=str(order_id),
        reply_to=reply_to,
    )
    await channel.default_exchange.publish(message, routing_key=PURCHASE_QUEUE)


async def main() -> None:
    arguments = _arguments()
    url = os.environ.get("GUICHET_AMQP_URL")
    if not url:
        sys.exit("GUICHET_AMQP_URL is not set")
    if arguments.duplicate:
        only = uuid4()
        order_ids = [only, only]
    else:
        order_ids = [uuid4() for _ in range(arguments.count)]

    async with await aio_pika.connect(url) as connection:
        channel = await connection.channel(publisher_confirms=True)
        await channel.declare_queue(
            PURCHASE_QUEUE,
            durable=PURCHASE_QUEUE_DURABLE,
            arguments=purchase_queue_arguments(),
        )
        replies = await channel.declare_queue(
            reply_queue_name(socket.gethostname()), exclusive=REPLY_QUEUE_EXCLUSIVE
        )
        for order_id in order_ids:
            await _publish(channel, order_id, replies.name)
            await asyncio.sleep(arguments.interval)
        distinct = set(order_ids)
        print(
            f"published {len(order_ids)} purchase messages, "
            f"{len(distinct)} distinct order ids, reply queue {replies.name}"
        )
        if arguments.duplicate:
            print(f"order id published twice: {order_ids[0]}")

        results: dict[UUID, str] = {}
        received = 0
        async with replies.iterator() as outcomes:
            while len(results) < len(distinct):
                try:
                    async with asyncio.timeout(arguments.quiet_seconds):
                        message = await anext(outcomes)
                except TimeoutError:
                    break
                await message.ack()
                outcome = OutcomeMessage.model_validate_json(message.body)
                results[outcome.order_id] = outcome.result
                received += 1

    tally = Counter(results.values())
    print(
        f"outcomes received {received} for {len(results)} order ids: "
        f"confirmed {tally['confirmed']}, rejected {tally['rejected']}, "
        f"order ids without an outcome {len(distinct) - len(results)}"
    )


if __name__ == "__main__":
    asyncio.run(main())
