{
  "yemot_root": "3/1",
  "poll_seconds": 30,
  "max_queue_size": 10,
  "max_uploads_24h": 18,
  "max_per_source_24h": 5,
  "max_story_age_minutes": 150,
  "startup_latest_per_source": 1,
  "max_files_per_folder": 800,
  "retry_fairness_after": 3,
  "sources": [
    {
      "id": "kan11",
      "name": "כאן 11",
      "extension": 1,
      "hosts": [
        "kan.org.il"
      ],
      "article_path": "^/content/kan-news/(?:politic|defense|arabworld|local|global|economic|law|culture|health|tech|science)/[0-9]+/?$",
      "listings": [
        {
          "kind": "html",
          "url": "https://www.kan.org.il/lobby/news/"
        },
        {
          "kind": "html",
          "url": "https://www.kan.org.il/content/kan-news/"
        },
        {
          "kind": "html",
          "url": "https://www.kan.org.il/"
        },
        {
          "kind": "html",
          "url": "https://www.kan.org.il/umbraco/surface/WhatsHappeningSurface/GetNews"
        }
      ]
    },
    {
      "id": "n12",
      "name": "קשת 12",
      "extension": 2,
      "hosts": [
        "n12.co.il",
        "mako.co.il"
      ],
      "article_path": "^/news-(?:politics|israel|diplomatic|military|world|law|science|health|money|environment|local)/[0-9]{4}_q[1-4]/Article-[a-z0-9]+\\.htm$",
      "listings": [
        {
          "kind": "html",
          "url": "https://www.n12.co.il/"
        },
        {
          "kind": "rss",
          "url": "https://rcs.mako.co.il/rss/news-israel.xml"
        }
      ]
    },
    {
      "id": "news13",
      "name": "רשת 13",
      "extension": 3,
      "hosts": [
        "13tv.co.il"
      ],
      "article_path": "^/item/news/(?:politics|domestic|abroad|economics|health|environment|science|technology)/(?:[^/]+/)*[a-z0-9-]+-[0-9]{6,}/?$",
      "listings": [
        {
          "kind": "html",
          "url": "https://13tv.co.il/news/"
        },
        {
          "kind": "html",
          "url": "https://13tv.co.il/newsite/news/"
        },
        {
          "kind": "html",
          "url": "https://13tv.co.il/writer/13-news/"
        }
      ]
    },
    {
      "id": "c14",
      "name": "עכשיו 14",
      "extension": 4,
      "hosts": [
        "c14.co.il",
        "now14.co.il"
      ],
      "article_path": "^/article/[0-9]+/?$",
      "listings": [
        {
          "kind": "rss",
          "url": "https://www.c14.co.il/feed/"
        },
        {
          "kind": "html",
          "url": "https://www.c14.co.il/"
        },
        {
          "kind": "rss",
          "url": "https://www.now14.co.il/feed/"
        }
      ]
    },
    {
      "id": "ynet",
      "name": "ווינט",
      "extension": 5,
      "hosts": [
        "ynet.co.il"
      ],
      "article_path": "^/news/article/[a-z0-9]+/?$",
      "listings": [
        {
          "kind": "rss",
          "url": "https://www.ynet.co.il/Integration/StoryRss2.xml"
        },
        {
          "kind": "html",
          "url": "https://www.ynet.co.il/news"
        }
      ]
    }
  ]
}
