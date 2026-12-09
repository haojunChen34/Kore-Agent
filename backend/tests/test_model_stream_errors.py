"""Synthetic provider streams: HTTP success must not hide a protocol failure."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

from kore_next.agent import ModelClient
from kore_next.config import Settings


class ModelStreamErrorTests(unittest.IsolatedAsyncioTestCase):
    async def check_stream(self, events, style='chat_completions', provider='openai', fail=True):
        count = 0
        real_client = httpx.AsyncClient
        async def handler(request):
            nonlocal count
            count += 1
            data = ''.join('data: '+json.dumps(event)+'\n\n' for event in events)+'data: [DONE]\n\n'
            return httpx.Response(200,content=data.encode(),headers={'content-type':'text/event-stream'})
        def factory(*args, **kwargs):
            return real_client(transport=httpx.MockTransport(handler),**kwargs)
        model = ModelClient(Settings(data_dir=Path(tempfile.gettempdir())/'unused-stream-test'),{
            'provider':provider,'model':'synthetic','base_url':'https://example.invalid/v1',
            'api_key':'synthetic-key','api_style':style})
        sink=AsyncMock()
        with patch('kore_next.agent.httpx.AsyncClient',side_effect=factory):
            if fail:
                with self.assertRaisesRegex(RuntimeError,'Model provider stream error'):
                    await model.complete([{'role':'user','content':'synthetic'}],[],[],on_text_delta=sink)
                result=None
            else:
                result=await model.complete([{'role':'user','content':'synthetic'}],[],[],on_text_delta=sink)
        self.assertEqual(count,1)  # No silent replay of a partly consumed stream.
        return result,sink

    async def test_chat_error_then_zero_usage_is_not_empty_success(self):
        await self.check_stream([{'error':{'code':'upstream_stream_break','message':'capacity temporarily unavailable'}},
            {'choices':[],'usage':{'prompt_tokens':20,'completion_tokens':0}}])

    async def test_partial_text_then_error_fails_without_replay(self):
        _,sink=await self.check_stream([{'choices':[{'delta':{'content':'partial'}}]},
            {'error':{'message':'upstream disconnected'}}])
        sink.assert_awaited_once_with('partial')

    async def test_chat_success_and_usage_are_preserved(self):
        result,_=await self.check_stream([{'choices':[{'delta':{'content':'OK'}}]},
            {'choices':[],'usage':{'prompt_tokens':9,'completion_tokens':5,'total_tokens':14}}],fail=False)
        self.assertEqual(result.content,'OK')
        self.assertEqual(result.usage['total_tokens'],14)

    async def test_responses_failed_and_incomplete_are_errors(self):
        for kind in ('response.failed','response.incomplete'):
            with self.subTest(kind=kind):
                await self.check_stream([{'type':kind,'response':{'error':{'message':'upstream failure'}}}],style='responses')

    async def test_anthropic_error_event_is_failure(self):
        await self.check_stream([{'type':'error','error':{'type':'overloaded_error','message':'busy'}}],provider='anthropic')

    def test_error_detail_is_redacted_and_bounded(self):
        with self.assertRaises(RuntimeError) as caught:
            ModelClient._raise_for_stream_error({'error':{'message':'api_key=abcdefghijklmnop '+'x'*1000}})
        self.assertNotIn('abcdefghijklmnop',str(caught.exception))
        self.assertLess(len(str(caught.exception)),850)


if __name__=='__main__':
    unittest.main()
