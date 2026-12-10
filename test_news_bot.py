from json import dumps
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, main
from unittest.mock import Mock, patch

import news_bot as bot
from publishers import Story, canonical_url, inspect_article, reason_to_skip
from speech import clean_for_tts

NOW = 1800000000.0


class NewsBotTests(TestCase):
    def setUp(self):
        self.settings = bot.config()
        self.sources = {src["id"]: src for src in self.settings["sources"]}

    def test_source_paths_and_live_blog(self):
        cases = {
            "kan11": "https://www.kan.org.il/content/kan-news/local/1128576/",
            "n12": "https://www.mako.co.il/news-politics/2026_q4/Article-c00ffee.htm",
            "news13": "https://13tv.co.il/item/news/domestic/internal/abc-905500001/",
            "c14": "https://www.c14.co.il/article/1837100",
            "ynet": "https://www.ynet.co.il/news/article/abc123",
        }
        self.assertEqual([source["extension"] for source in self.sources.values()], [1, 2, 3, 4, 5])
        for feed, url in cases.items():
            self.assertEqual(canonical_url(self.sources[feed], "", url + "?utm_source=test"), url)
        self.assertFalse(canonical_url(self.sources["news13"], "",
                                      "https://13tv.co.il/item/news/politics/security/day-764-905500001/"))

    def test_filters(self):
        cases = (
            ("כותרת שגרתית", "", ("ממומן",), "sponsored"),
            ("כותרת שגרתית", "כתבה בשיתוף המותג", (), "sponsored"),
            ("כותרת שגרתית", "", ("שיווקי",), "sponsored"),
            ("עדכונים שוטפים מהכנסת", "", (), "live-or-brief"),
            ("הדיון נפתח | מתעדכן", "", (), "live-or-brief"),
            ("מבזק חדשות מהבוקר", "", (), "live-or-brief"),
            ("קבוצת הכדורסל נערכה למשחק", "", ("ספורט",), "sports"),
            ("טיול באזור האצטדיון", "המשטרה תכוון את התנועה בעת ההפגנה", (), ""),
        )
        for title, text, labels, expected in cases:
            self.assertEqual(reason_to_skip(title, text, labels), expected)

    def test_structured_live_article_is_blocked(self):
        source = self.sources["ynet"]
        url = "https://www.ynet.co.il/news/article/abc123"
        response = Mock(url=url, content=b'<script type="application/ld+json">{"@type":"LiveBlogPosting"}</script>')
        with patch("publishers.fetch", return_value=response):
            self.assertEqual(inspect_article(source, Story(source["id"], url, "כותרת")), (None, "live-or-brief"))

    def test_first_scan_baseline_and_new_sponsored_story(self):
        source = self.sources["c14"]
        url = "https://www.c14.co.il/article/1837100"
        story = Story(source["id"], url, "אירוע חדשותי באזור המרכז", "פתיח המערכת", NOW)
        with patch.object(bot, "read_listing", return_value=([story], "")):
            _, selected, seen, error, _ = bot.scan_source(source, self.settings, set(), False, NOW)
        self.assertEqual((selected, seen, error), ([], [url], ""))
        tagged = Story(source["id"], url, story.title, labels=("ממומן",), published=NOW)
        with patch.object(bot, "read_listing", return_value=([tagged], "")):
            _, selected, seen, _, reasons = bot.scan_source(source, self.settings, set(), True, NOW)
        self.assertEqual((selected, seen, reasons), ([], [url], {"sponsored": 1}))

    def test_duplicates_are_source_scoped_and_speech_normalizes_hebrew(self):
        base = {"source": "kan11", "url": "one", "title": "הממשלה אישרה את הגדלת תקציב הבריאות בישראל"}
        self.assertTrue(bot.similar(base, dict(base, url="two", title=base["title"] + "!")))
        self.assertFalse(bot.similar(base, dict(base, source="ynet")))
        self.assertEqual(clean_for_tts("ב-10/12/2026 ג'יימס הגיע ל אולם"), "בעשרה בדצמבר אלפיים עשרים ושש גיימס הגיע לאולם")

    def test_summary_is_not_article_body(self):
        source = self.sources["ynet"]
        url = "https://www.ynet.co.il/news/article/abc123"
        summary = "תקציר פרסום קצר של המפרסם " * 12
        response = Mock(url=url, content=f'<meta name="description" content="{summary}">'.encode())
        with patch("publishers.fetch", return_value=response):
            self.assertEqual(inspect_article(source, Story("ynet", url, "כותרת", summary)), (None, "body-unavailable"))
        body = "תוכן גוף הכתבה מספק פרטים נוספים על האירוע שהתרחש הבוקר. " * 6
        data = {"@type": "NewsArticle", "headline": "כותרת", "description": summary, "articleBody": body}
        response.content = f'<script type="application/ld+json">{dumps(data, ensure_ascii=False)}</script>'.encode()
        with patch("publishers.fetch", return_value=response):
            item, reason = inspect_article(source, Story("ynet", url, "כותרת", summary))
        self.assertEqual(reason, "")
        self.assertEqual(item.body, body.strip())

    def test_scanner_keeps_same_headline_from_two_sources(self):
        common = "הממשלה אישרה את הגדלת תקציב הבריאות בישראל"
        with TemporaryDirectory() as folder:
            state = bot.load_state(Path(folder) / "state.json")

        def result(src, *_):
            url = f"https://{src['hosts'][0]}/article-example"
            if src["id"] not in ("kan11", "ynet"):
                return src["id"], [], [], "", {}
            story = Story(src["id"], url, common, published=NOW, body="גוף הכתבה")
            return src["id"], [asdict(story)], [url], "", {}

        with patch.object(bot, "scan_source", side_effect=result), patch.object(bot.time, "time", return_value=NOW):
            bot.scan(self.settings, state)
        self.assertEqual({item["source"] for item in state["pending"]}, {"kan11", "ynet"})

    def test_upload_route_and_global_spacing(self):
        with TemporaryDirectory() as folder:
            state_path = Path(folder) / "state.json"
            state = bot.load_state(state_path)
            state["pending"] = [
                asdict(Story("news13", "https://13tv.co.il/test", "חדשות מעיר בצפון", "פרטים נוספים", NOW, body="גוף הידיעה")),
                asdict(Story("ynet", "https://www.ynet.co.il/test", "חדשות מהערב", "פרטים נוספים", NOW - 1, body="גוף אחר")),
            ]
            transport = Mock()
            transport.session_token.return_value = "demo"
            transport.upload.return_value = True
            with patch.object(bot.time, "time", return_value=NOW), patch.object(bot, "ROOT", "7/1"),                     patch.object(bot, "DRY_RUN", False), patch.object(bot, "generate_structured_audio", return_value=True) as speak:
                bot.publish_one(self.settings, state, state_path, transport)
                bot.publish_one(self.settings, state, state_path, transport)
            self.assertEqual(speak.call_args.args[0], "גוף הידיעה")
            self.assertEqual(transport.upload.call_count, 1)
            self.assertEqual(transport.upload.call_args.args[1], "ivr2:7/1/3/")
            self.assertEqual(state["sent"][0]["outcome"], "confirmed")
            self.assertEqual(bot.load_state(state_path)["sent"][0]["outcome"], "attempted")
            self.assertEqual(len(state["pending"]), 1)


if __name__ == "__main__":
    main()
