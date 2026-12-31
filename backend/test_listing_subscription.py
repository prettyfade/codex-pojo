import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch
from contextlib import closing
from fastapi import HTTPException
from backend import listing_codex as c, listing_jobs as jobs, listing_chat as chat, listing_runtime, product_sheets as ps


class SubscriptionTests(unittest.TestCase):
    def test_lower_window_and_spending_guard(self):
        rate=dict(primary=dict(usedPercent=5),secondary=dict(usedPercent=88))
        self.assertEqual(c.quota(dict(rateLimits=rate))['left'],12)
        self.assertEqual(c.quota(dict(rateLimits=rate,ordinaryUsageAllowed=False))['left'],0)
        self.assertEqual(c.quota({})['left'],0)

    def test_reserve_and_batch_guard(self):
        srv=c.Server()
        with patch.object(srv,'refresh',return_value=dict(left=10,windows=[{}])):
            with self.assertRaises(HTTPException):
                srv.generate('','',{},[],())
        token=listing_runtime.checkpoint.set(lambda:None)
        try:
            with patch.object(srv,'refresh',return_value=dict(left=19,windows=[{}])):
                with self.assertRaises(c.Hold):
                    srv.generate('','',{},[],())
            with self.assertRaises(c.Hold):
                srv.failure({'message':'429'})
            self.assertGreater(srv.retry_at,0)
        finally:
            listing_runtime.checkpoint.reset(token)

    def test_no_api_account(self):
        srv=c.Server()
        with patch.object(srv,'start'),patch.object(srv,'rpc',return_value={'account':{'type':'apiKey'}}):
            with self.assertRaises(HTTPException):
                srv.refresh()

    def test_cached_request_is_scoped_to_draft(self):
        saved=jobs.Saved()
        marker=c.cache_step.set(saved.step)
        try:
            with patch.object(c.server,'generate',return_value={'ok':1}) as mock:
                for text in ('one','one','two'):
                    c.write('test',text,{})
                self.assertEqual(mock.call_count,2)
        finally:
            c.cache_step.reset(marker)

    def test_resume_only_subscription_hold(self):
        with tempfile.TemporaryDirectory() as tmp,patch.object(ps,'DB',Path(tmp)/'jobs.db'):
            with closing(jobs.connect()) as db,db:
                db.execute('create table listing_jobs(draft,layout,options,status,step,run_id,saved)')
                for i,(provider,status) in enumerate([('codex','处理中'),('hybrid','排队中'),('local','排队中'),('codex','已暂停'),('codex','失败')]):
                    db.execute('insert into listing_jobs values(?,?,?,?,?,?,?)',(i,'a',jobs.json.dumps(dict(provider=provider)),status,'','token','kept'))
            jobs.hold_queue('quota')
            with patch.object(c.server,'status',side_effect=[dict(left=12),dict(left=51)]):
                self.assertFalse(jobs.resume_subscription())
                self.assertTrue(jobs.resume_subscription())
            with closing(jobs.connect()) as db:
                self.assertEqual(db.execute('select status,saved from listing_jobs order by draft').fetchall(),
                                 [(s,'kept') for s in ['排队中','排队中','排队中','已暂停','失败']])

    def test_skills_and_no_fallback(self):
        plan=chat.plan_skills({'template':{'name':'淋浴门'}},'auto')
        self.assertEqual(plan,(c.SKILLS[0],c.SKILLS[2]))
        with patch('backend.listing_copy_ai.product_table_guide',return_value='guide'),patch.object(c,'write',side_effect=HTTPException(429,'hold')) as request,patch.object(chat.agent_llm,'ask') as fallback:
            with self.assertRaises(HTTPException):
                chat.ask('auto','{}',[],plan)
            self.assertEqual(request.call_args.kwargs['skills'],plan)
            with patch.object(chat, 'engines_found',dict(codex=True,claude=True)):
                with self.assertRaises(HTTPException):
                    chat.ask('auto','{}',[])
            fallback.assert_not_called()
