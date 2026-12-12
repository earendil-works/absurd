import asyncio
import json
from uuid import UUID, uuid4

from absurd_sdk import Absurd, AsyncAbsurd


class UUIDJSON:
    def __init__(self, binary=False):
        self.binary = binary

    def dumps(self, value):
        def encode(obj):
            if isinstance(obj, UUID):
                return {"$uuid": str(obj)}
            raise TypeError(type(obj))

        data = json.dumps(value, default=encode)
        return data.encode() if self.binary else data

    def loads(self, data):
        def decode(obj):
            return UUID(obj["$uuid"]) if obj.keys() == {"$uuid"} else obj

        return json.loads(data, object_hook=decode)


def test_json_module_replay_and_connection_isolation(conn, queue_name):
    queue = queue_name()
    client = Absurd(conn, queue, json_module=UUIDJSON())
    client.create_queue()
    original, event = uuid4(), uuid4()
    steps = []

    @client.register_task("store")
    def store(params, ctx):
        def remember():
            steps.append(params)
            return params

        saved = ctx.step("remember", remember)
        return [saved, ctx.await_event("ready")]

    task_id = client.spawn("store", original)["task_id"]
    client.work_batch()
    client.emit_event("ready", event)
    client.work_batch()

    assert steps == [original]
    assert client.fetch_task_result(task_id).result == [original, event]
    plain = Absurd(conn, queue)
    assert plain.fetch_task_result(task_id).result == [
        {"$uuid": str(original)},
        {"$uuid": str(event)},
    ]


def test_async_json_module(db_dsn, queue_name):
    async def run():
        client = AsyncAbsurd(db_dsn, queue_name(), json_module=UUIDJSON(binary=True))
        try:
            await client.create_queue()
            original = uuid4()

            @client.register_task("echo")
            async def echo(params, ctx):
                assert params == original
                await ctx.emit_event("ready", params)
                return await ctx.await_event("ready")

            task_id = (await client.spawn("echo", original))["task_id"]
            await client.work_batch()
            assert (
                await client.await_task_result(task_id, timeout=1000)
            ).result == original
        finally:
            await client.close()

    asyncio.run(run())
