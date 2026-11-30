package agents

import "testing"

func TestIsEnglishArticle(t *testing.T) {
	cases := []struct {
		name     string
		declared string
		title    string
		summary  string
		want     bool
	}{
		{
			name:     "standard english headline",
			declared: "en",
			title:    "Conservatives win Spain's election but need far right to govern",
			want:     true,
		},
		{
			name:     "english headline with foreign proper nouns",
			declared: "",
			title:    "Mauritania rescues 3,187 migrants off its coast in ten days",
			want:     true,
		},
		{
			name:     "english headline with short bilingual masthead",
			declared: "",
			title:    "Taiwan votes to end nuclear-free policy – MACAU DAILY TIMES 澳門每日時報",
			want:     true,
		},
		{
			name:     "japanese headline despite en feed declaration",
			declared: "en",
			title:    "北朝鮮の金正恩総書記が訪中へ 中国が発表 習近平氏が招待",
			want:     false,
		},
		{
			name:     "chinese headline with empty declaration",
			declared: "",
			title:    "外交部就中美经贸磋商最新进展答记者问",
			want:     false,
		},
		{
			name:     "declared non-english xml feed",
			declared: "ja",
			title:    "Tokyo market update",
			want:     false,
		},
		{
			name:     "indonesian headline despite en declaration",
			declared: "en",
			title:    "Pasukan Stabilisasi Internasional diizinkan masuk Gaza, lucuti Hamas",
			summary:  "Pemerintah setempat mengumumkan langkah baru terkait situasi keamanan di kawasan tersebut.",
			want:     false,
		},
		{
			name:     "spanish headline despite en declaration",
			declared: "en",
			title:    "Realizan evento cultural de solidaridad con Cuba en Recife, Brasil",
			summary:  "Organizaciones sociales celebraron una jornada dedicada a la cultura y la cooperación regional.",
			want:     false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isEnglishArticle(tc.declared, tc.title, tc.summary); got != tc.want {
				t.Errorf("isEnglishArticle(%q, %q) = %v, want %v", tc.declared, tc.title, got, tc.want)
			}
		})
	}
}
