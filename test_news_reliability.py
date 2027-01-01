"""Offline regression tests: no live TTS, news fetch or Yemot mutation."""
import math, subprocess, tempfile, unittest, wave, time
from array import array
from pathlib import Path
from unittest.mock import patch
from types import SimpleNamespace
import speech, news_bot as bot, publishers
import scheduled_news, setup_ffmpeg
import os


def fake_mp3():
    # Non-music synthetic speech-like pulses separated by a short interior gap.
    pcm = array('h', [0]*2400 + [int(450*math.sin(i*0.61)) for i in range(1600)] +
        [0]*320 + [int(450*math.sin(i*0.53)) for i in range(1600)] + [0]*2400)
    return subprocess.run(['ffmpeg','-v','error','-f','s16le','-ar','8000','-ac','1','-i','pipe:0',
        '-c:a','libmp3lame','-f','mp3','pipe:1'],input=pcm.tobytes(),capture_output=True,check=True).stdout


def row(id, url='https://x.com/C14_news/status/99', title='כותרת זהה', channel='channel14_news'):
    return dict(source='c14', url=url, title=title, telegram_post_id=f'{channel}/{id}', published=time.time(),body='בדיקה')


class Reliability(unittest.TestCase):
    def test_no_midword_normal(self):
        words=' '.join(['חדשות חשובות היום בעקבות ההודעה הרשמית של הוועדה']*12)
        chunks=speech.split_text_by_punctuation(words)
        self.assertEqual(words,' '.join(chunks));self.assertTrue(all(len(c)<=100 for c in chunks))
    def test_overlong_token_never_split_midword(self):
        with self.assertRaisesRegex(ValueError,'Unbroken'):
            speech.split_text_by_punctuation('א'*110)
    def test_silent_edges_trim_interior_untouched(self):
        data=array('h',[0]*2400+[45]*800+[0]*400+[55]*800+[0]*2400)
        out=speech._trim_excess_edge_silence(data)
        self.assertEqual(out,array('h',[0]*320+[45]*800+[0]*400+[55]*800+[0]*480))
    def test_each_mp3_decode_and_wav(self):
        blob=fake_mp3()
        with tempfile.TemporaryDirectory() as d,patch.object(speech,'_render_segments',side_effect=lambda c,p:iter([blob]*len(c))):
            dest=Path(d)/'out.wav';self.assertTrue(speech.generate_structured_audio('הודעה אחת.\nהודעה שנייה.',str(dest),d))
            with wave.open(str(dest),'rb') as wav:
                self.assertEqual((wav.getnchannels(),wav.getsampwidth(),wav.getframerate()),(1,2,8000))
                self.assertGreater(wav.getnframes(),3000);self.assertLess(wav.getnframes(),13000)
    def test_partial_stream_rejected(self):
        blob=fake_mp3()
        with tempfile.TemporaryDirectory() as d,patch.object(speech,'_render_segments',return_value=iter([blob])):
            dest=Path(d)/'out.wav'
            with self.assertRaisesRegex(RuntimeError,'Incomplete'):
                speech.generate_structured_audio('הודעה אחת.\nהודעה שנייה.',str(dest),d)
            self.assertFalse(dest.exists())
    def test_edited_post_stays_same(self):
        self.assertTrue(bot.similar(row(55),row(55,url='https://x.com/C14_news/status/100',title='כותרת חדשה')))
        self.assertTrue(bot.similar(row(55),dict(row(55),source='other')))
    def test_distinct_id_and_channel_allowed_even_same_title_url(self):
        self.assertFalse(bot.similar(row(55),row(56)))
        self.assertFalse(bot.similar(row(55),row(55,channel='other_channel')))
    def test_web_exact_url_not_title(self):
        a=dict(source='ynet',url='https://example.invalid/1',title='כותרת זהה')
        b=dict(a,url='https://example.invalid/2')
        self.assertFalse(bot.similar(a,b));self.assertTrue(bot.similar(a,dict(a,title='שונה')))
    def test_ledger_persists_beyond_sent_pruning(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/'state.json';state=bot.load_state(f)
            state['sent']=[dict(row(55),outcome='confirmed',sent_at=0)]
            bot.save_state(f,state);s=bot.load_state(f);s['sent']=[];bot.save_state(f,s)
            s=bot.load_state(f);self.assertTrue(bot.already_telegram(s,row(55,title='ערוך',url='changed')))
            self.assertFalse(bot.already_telegram(s,row(56)))
    def test_parser_preserves_post_id(self):
        html='''<div class="tgme_widget_message" data-post="Channel14_News/77"><time datetime="2027-01-01T09:00:00+00:00"></time><div class="tgme_widget_message_text">הצוות הבכיר מסר היום פרטים חדשים על ההחלטה המשמעותית בישיבה האחרונה <a href="https://x.com/C14_news/status/99">מקור</a></div></div>'''
        rows=list(publishers.c14_social_stories(SimpleNamespace(content=html)))
        self.assertEqual(len(rows),1);self.assertEqual(rows[0].telegram_post_id,'channel14_news/77')
    def test_no_republish_after_uncertain_upload(self):
        src={'id':'c14','name':'c14','extension':4};settings={'sources':[src],'max_files_per_folder':150}
        bot.ROOT='3/1';calls=[]
        def render(item,file,folder): file.write_bytes(b'fake')
        def upload(*args): calls.append(1);raise TimeoutError('ambiguous')
        with tempfile.TemporaryDirectory() as d,patch.object(bot,'render_news_audio',side_effect=render),patch.object(bot,'DRY_RUN',False):
            path=Path(d)/'state.json';state=bot.load_state(path)
            yemot=SimpleNamespace(upload=upload,session_token=lambda:'fake')
            self.assertEqual(bot.publish_step(settings,state,path,yemot,startup_item=row(55)), 'unconfirmed')
            s=bot.load_state(path)
            self.assertEqual(bot.publish_step(settings,s,path,yemot,startup_item=row(55,title='חדש')), 'already-processed')
            self.assertEqual(len(calls),1)


    def test_audio_revision_preserves_existing_sources(self):
        state=bot.load_state(Path("/nonexistent/news-regression-state.json"))
        state.update(initialized=["old","gone"],bootstrap_revision="previous")
        settings={"sources":[{"id":"old"},{"id":"new"}]}
        seen={}
        def scan(source, options, identities, initialized, now):
            seen[source["id"]]=initialized
            return source["id"], [], [], "", {}, "rss"
        with patch.object(scheduled_news,"revision",return_value="audio-only-update"), patch.object(scheduled_news,"save_state"), patch.object(bot,"scan_source",side_effect=scan):
            self.assertEqual(scheduled_news.scan_once(settings,state),2)
        self.assertEqual(seen,{"old":True,"new":False})
        self.assertEqual(state["initialized"],["old"])

    def test_static_ffmpeg_fallback(self):
        import imageio_ffmpeg
        self.assertEqual(imageio_ffmpeg.__version__,"0.6.0")
        bundled=Path(imageio_ffmpeg.get_ffmpeg_exe()).resolve()
        self.assertTrue(setup_ffmpeg.usable(bundled))
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"github_path"
            with patch.object(setup_ffmpeg.shutil,"which",return_value=None), patch.dict(os.environ,{"RUNNER_TEMP":tmp,"GITHUB_PATH":str(path)}):
                setup_ffmpeg.prepare()
            folder=Path(path.read_text().strip())
            link=folder/"ffmpeg"
            self.assertTrue(link.is_symlink())
            self.assertEqual(link.resolve(),bundled)

if __name__=='__main__':unittest.main()
