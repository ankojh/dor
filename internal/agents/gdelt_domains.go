package agents

// defaultGDELTBlockedDomains is the low-signal blocklist used when
// GDELTDomainMode is "open" (the default). It filters out clickbait,
// pop-culture/gossip listicles, social/UGC platforms, shopping domains, and
// automated stock/press-release wire spam while letting global, national, and
// local news outlets flow through. A domain matches its subdomains too, so
// "boredpanda.com" also blocks "www.boredpanda.com". Explicit entries in
// --gdelt-extra-domains override this blocklist.
var defaultGDELTBlockedDomains = []string{
	// Social, UGC, video, wikis, and shopping.
	"reddit.com", "youtube.com", "youtu.be", "tiktok.com", "instagram.com",
	"facebook.com", "fb.com", "pinterest.com", "tumblr.com", "quora.com",
	"medium.com", "ebay.com", "amazon.com", "etsy.com", "craigslist.org",
	"imdb.com", "goodreads.com", "wikipedia.org", "fandom.com", "wikia.com",

	// Clickbait, listicles, gossip, lifestyle, gaming, and consumer-tech farms.
	"boredpanda.com", "buzzfeed.com", "upworthy.com", "distractify.com",
	"cheezburger.com", "digg.com", "iheart.com",
	"makeuseof.com", "howtogeek.com", "screenrant.com", "gamerant.com",
	"cbr.com", "collider.com", "movieweb.com", "slashgear.com", "bgr.com",
	"tomsguide.com", "tomshardware.com", "pocket-lint.com",
	"androidpolice.com", "xda-developers.com",
	"kotaku.com", "ign.com", "polygon.com", "dexerto.com",
	"sportskeeda.com", "essentiallysports.com",
	"tmz.com", "eonline.com", "people.com", "usmagazine.com", "pagesix.com",
	"perezhilton.com", "justjared.com", "popsugar.com", "refinery29.com",
	"cosmopolitan.com", "elle.com", "vogue.com", "gq.com", "esquire.com",
	"menshealth.com", "womenshealthmag.com",
	"allrecipes.com", "delish.com", "tastingtable.com", "mashed.com",
	"thelist.com", "nickiswift.com", "looper.com", "grunge.com",
	"hotcars.com", "carscoops.com", "jalopnik.com",

	// Press-release syndicators and automated stock-alert farms.
	"prnewswire.com", "businesswire.com", "globenewswire.com",
	"einpresswire.com", "accesswire.com", "openpr.com",
	"24-7pressrelease.com", "issuewire.com",
	"benzinga.com", "seekingalpha.com", "fool.com", "zacks.com",
	"tipranks.com", "marketbeat.com", "americanbankingnews.com",
	"tickerreport.com", "thelincolnianonline.com", "etfdailynews.com",
}

// defaultGDELTDomains is the curated source-quality allowlist used when
// GDELTDomainMode is "allowlist". A domain matches its subdomains too, so
// "theguardian.com" also matches "www.theguardian.com".
//
// Extend it with --gdelt-extra-domains for a deployment-specific addition.
var defaultGDELTDomains = []string{
	// International broadcasters and wire services.
	"bbc.co.uk", "bbc.com", "aljazeera.com", "dw.com", "france24.com",
	"npr.org", "pbs.org", "cbc.ca", "abc.net.au", "theguardian.com",
	"reuters.com", "apnews.com", "afp.com", "cnn.com", "cnbc.com",
	"sky.com", "skynews.com", "euronews.com", "nhk.or.jp",
	"channelnewsasia.com", "cna.asia", "voanews.com", "rfi.fr",
	"trtworld.com", "aa.com.tr", "wionews.com", "rte.ie", "rnz.co.nz",
	"sbs.com.au", "9news.com.au", "yahoo.com", "msn.com",

	// Newspapers of record and national outlets (US, UK, Western & Northern Europe).
	"nytimes.com", "washingtonpost.com", "wsj.com", "usatoday.com",
	"latimes.com", "politico.com", "politico.eu", "thehill.com", "axios.com",
	"theatlantic.com", "time.com", "newsweek.com", "foreignpolicy.com",
	"foreignaffairs.com", "propublica.org", "nbcnews.com", "cbsnews.com",
	"abcnews.go.com", "abcnews.com", "foxnews.com", "msnbc.com",
	"bloomberg.com", "ft.com", "economist.com", "semafor.com", "vox.com",
	"slate.com", "thedailybeast.com", "theintercept.com", "nypost.com",
	"chicagotribune.com", "bostonglobe.com", "sfchronicle.com",
	"seattletimes.com", "dallasnews.com", "miamiherald.com", "inquirer.com",
	"startribune.com", "denverpost.com", "ajc.com", "houstonchronicle.com",
	"telegraph.co.uk", "thetimes.co.uk", "independent.co.uk", "mirror.co.uk",
	"standard.co.uk", "metro.co.uk", "dailymail.co.uk", "express.co.uk",
	"scotsman.com", "heraldscotland.com", "walesonline.co.uk",
	"manchestereveningnews.co.uk", "belfasttelegraph.co.uk",
	"irishtimes.com", "irishexaminer.com", "thejournal.ie",
	"independent.ie", "breakingnews.ie",
	"lemonde.fr", "lefigaro.fr", "franceinfo.fr", "liberation.fr",
	"leparisien.fr", "lesechos.fr", "ouest-france.fr", "20minutes.fr", "bfmtv.com",
	"elpais.com", "elmundo.es", "eldiario.es", "lavanguardia.com",
	"abc.es", "20minutos.es", "elconfidencial.com", "rtve.es",
	"corriere.it", "repubblica.it", "ansa.it", "lastampa.it",
	"ilsole24ore.com", "rainews.it",
	"spiegel.de", "zeit.de", "faz.net", "sueddeutsche.de", "welt.de",
	"handelsblatt.com", "tagesschau.de", "n-tv.de", "focus.de", "stern.de",
	"nrc.nl", "volkskrant.nl", "dutchnews.nl", "nos.nl", "nu.nl", "telegraaf.nl", "ad.nl",
	"lecho.be", "standaard.be", "vrt.be", "lesoir.be", "lalibre.be", "hln.be",
	"politiken.dk", "cphpost.dk", "thelocal.dk", "dr.dk", "berlingske.dk",
	"aftenposten.no", "nrk.no", "thelocal.no", "vg.no", "dagbladet.no",
	"dn.se", "svd.se", "thelocal.se", "sverigesradio.se", "svt.se", "aftonbladet.se",
	"hs.fi", "yle.fi", "iltalehti.fi",
	"mbl.is", "ruv.is", "icelandmonitor.mbl.is",
	"publico.pt", "dn.pt", "portugalresident.com",
	"ekathimerini.com", "kathimerini.gr",
	"cyprus-mail.com", "timesofmalta.com",
	"swissinfo.ch", "nzz.ch", "letemps.ch", "tagesanzeiger.ch",
	"derstandard.at", "diepresse.com", "orf.at",

	// Central and eastern Europe, Russia, Ukraine, the Balkans, Caucasus, Central Asia.
	"notesfrompoland.com", "wyborcza.pl", "onet.pl", "tvpworld.com",
	"expats.cz", "praguemorning.cz", "hungarytoday.hu", "telex.hu",
	"romania-insider.com", "hotnews.ro", "sofiaglobe.com", "novinite.com",
	"balkaninsight.com", "n1info.rs", "n1info.ba", "total-croatia-news.com",
	"english.sta.si", "b92.net", "danas.rs",
	"news.err.ee", "lrt.lt", "eng.lsm.lv",
	"kyivindependent.com", "kyivpost.com", "ukrinform.net", "ukrinform.ua",
	"pravda.com.ua", "unian.info", "rbc.ua", "nv.ua", "euromaidanpress.com",
	"themoscowtimes.com", "meduza.io", "novayagazeta.eu", "tass.com", "interfax.com",
	"belsat.eu", "euroradio.fm", "rferl.org", "eurasianet.org",
	"astanatimes.com", "akipress.com", "oc-media.org", "civil.ge", "jam-news.net",

	// Middle East and Africa.
	"arabnews.com", "gulfnews.com", "khaleejtimes.com", "thenationalnews.com",
	"gulf-times.com", "qatar-tribune.com", "arabianbusiness.com",
	"alarabiya.net", "al-monitor.com", "middleeasteye.net",
	"middleeastmonitor.com", "newarab.com", "english.aawsat.com",
	"timesofisrael.com", "jpost.com", "haaretz.com", "ynetnews.com",
	"i24news.tv", "israelhayom.com", "globes.co.il", "calcalistech.com",
	"maannews.net", "tehrantimes.com", "iranintl.com",
	"rudaw.net", "shafaq.com", "iraqinews.com", "jordantimes.com",
	"lorientlejour.com", "naharnet.com",
	"hurriyetdailynews.com", "dailysabah.com", "duvarenglish.com", "bianet.org",
	"egyptindependent.com", "ahram.org.eg", "sudantribune.com",
	"moroccoworldnews.com", "theafricareport.com", "allafrica.com",
	"mg.co.za", "dailymaverick.co.za", "news24.com", "iol.co.za",
	"timeslive.co.za", "ewn.co.za", "sabcnews.com", "citizen.co.za",
	"premiumtimesng.com", "punchng.com", "vanguardngr.com", "guardian.ng",
	"businessday.ng", "dailytrust.com", "thisdaylive.com", "channelstv.com",
	"thenationonlineng.net", "thecable.ng",
	"ghanaweb.com", "graphic.com.gh", "citinewsroom.com", "myjoyonline.com",
	"theeastafrican.co.ke", "nation.africa", "the-star.co.ke", "standardmedia.co.ke",
	"monitor.co.ug", "newvision.co.ug", "thecitizen.co.tz",
	"ethiopia-insight.com", "addisstandard.com",
	"newsday.co.zw", "lusakatimes.com", "thetimes.co.zm",
	"thenewhumanitarian.org", "reliefweb.int", "devex.com", "passblue.com",
	"globalvoices.org", "humanglemedia.com", "zawya.com",

	// South Asia.
	"thehindu.com", "timesofindia.indiatimes.com", "hindustantimes.com",
	"indianexpress.com", "ndtv.com", "ndtvprofit.com", "thewire.in",
	"scroll.in", "theprint.in", "business-standard.com", "livemint.com",
	"economictimes.indiatimes.com", "telegraphindia.com", "deccanherald.com",
	"deccanchronicle.com", "thestatesman.com", "firstpost.com", "thequint.com",
	"news18.com", "indiatoday.in", "moneycontrol.com",
	"dawn.com", "tribune.com.pk", "thenews.com.pk", "geo.tv", "arynews.tv",
	"thedailystar.net", "dhakatribune.com", "prothomalo.com", "bdnews24.com",
	"kathmandupost.com", "myrepublica.nagariknetwork.com",
	"dailymirror.lk", "colombogazette.com", "tolonews.com", "pajhwok.com",

	// East and South-East Asia, Pacific.
	"scmp.com", "hongkongfp.com", "straitstimes.com", "todayonline.com",
	"malaymail.com", "thestar.com.my", "freemalaysiatoday.com", "nst.com.my",
	"thejakartapost.com", "jakartaglobe.id", "antaranews.com",
	"bangkokpost.com", "nationthailand.com", "e.vnexpress.net",
	"vietnamnews.vn", "mb.com.ph", "newsinfo.inquirer.net", "rappler.com",
	"philstar.com", "japantimes.co.jp", "kyodonews.net", "asahi.com",
	"mainichi.jp", "yomiuri.co.jp", "koreaherald.com", "koreatimes.co.kr",
	"yna.co.kr", "koreajoongangdaily.joins.com",
	"taipeitimes.com", "focustaiwan.tw", "taiwannews.com.tw",
	"asia.nikkei.com", "thediplomat.com", "eastasiaforum.org", "asiatimes.com", "nikkei.com",
	"smh.com.au", "theage.com.au", "news.com.au", "theaustralian.com.au", "afr.com",
	"fijitimes.com.fj", "postcourier.com.pg", "nzherald.co.nz", "stuff.co.nz", "1news.co.nz",

	// Americas.
	"theglobeandmail.com", "nationalpost.com", "ctvnews.ca", "globalnews.ca",
	"thestar.com", "financialpost.com", "bnnbloomberg.ca", "cp24.com",
	"citynews.ca", "montrealgazette.com", "vancouversun.com", "ottawacitizen.com",
	"calgaryherald.com", "edmontonjournal.com",
	"mexiconewsdaily.com", "eluniversal.com.mx", "reforma.com", "milenio.com",
	"batimes.com.ar", "infobae.com", "clarin.com", "lanacion.com.ar",
	"en.mercopress.com", "riotimesonline.com", "brazilian.report",
	"folha.uol.com.br", "estadao.com.br", "globo.com",
	"colombiareports.com", "eltiempo.com", "elespectador.com",
	"santiagotimes.cl", "emol.com", "latercera.com", "perureports.com", "elcomercio.pe",
	"jamaica-gleaner.com", "guardian.co.tt", "loopnews.com",
	"insightcrime.org", "dialogo-americas.com",

	// Climate, science, health, technology, finance, defence.
	"carbonbrief.org", "climatechangenews.com", "insideclimatenews.org",
	"grist.org", "e360.yale.edu", "mongabay.com", "nature.com", "science.org",
	"newscientist.com", "scientificamerican.com", "statnews.com",
	"phys.org", "livescience.com", "sciencedaily.com", "space.com", "theconversation.com",
	"technologyreview.com", "techcrunch.com", "theverge.com",
	"arstechnica.com", "wired.com", "theregister.com", "engadget.com",
	"venturebeat.com", "cnet.com", "zdnet.com", "bleepingcomputer.com",
	"thehackernews.com", "darkreading.com",
	"marketwatch.com", "finance.yahoo.com", "forbes.com",
	"businessinsider.com", "fortune.com",
	"defenseone.com", "breakingdefense.com", "warontherocks.com",
	"lawfaremedia.org", "justsecurity.org",

	// Multilateral and humanitarian.
	"un.org", "who.int", "unhcr.org", "icrc.org", "hrw.org", "amnesty.org",
	"worldbank.org", "imf.org", "nato.int", "europa.eu", "ec.europa.eu",
	"fao.org", "wfp.org", "unicef.org", "iom.int", "undp.org",
	"nrc.no", "rescue.org", "savechildren.org", "oxfam.org", "msf.org",
	"cdc.gov", "nih.gov", "ecdc.europa.eu", "ourworldindata.org",

	// Culture and sport, for the wire's breadth.
	"variety.com", "hollywoodreporter.com", "rollingstone.com", "billboard.com",
	"deadline.com", "artnet.com", "hyperallergic.com", "theartnewspaper.com",
	"espn.com", "theathletic.com",
}
