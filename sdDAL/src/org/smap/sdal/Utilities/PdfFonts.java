package org.smap.sdal.Utilities;

import java.io.File;
import java.util.logging.Level;
import java.util.logging.Logger;

import com.itextpdf.text.Font;
import com.itextpdf.text.FontFactory;
import com.itextpdf.text.Phrase;
import com.itextpdf.text.pdf.BaseFont;
import com.itextpdf.text.pdf.FontSelector;
import com.itextpdf.tool.xml.XMLWorkerFontProvider;

/*
 * The fonts used by all pdf generation.  Fonts are registered once per JVM under an alias
 * and looked up by that alias, so a change to the fonts here applies to every pdf.
 *
 * Aliases:
 *   Symbols			fontawesome, used for the link glyph
 *   default			Arial Unicode on Mac, DejaVu Sans on Linux
 *   notosans, notosansbold
 *   arabic
 *   bengali, bengalibold
 *   devanagari, devanagaribold
 */
public class PdfFonts {

	private static Logger log = Logger.getLogger(PdfFonts.class.getName());

	public static final String SYMBOLS = "Symbols";
	public static final String DEFAULT = "default";
	public static final String NOTO = "notosans";
	public static final String NOTO_BOLD = "notosansbold";
	public static final String ARABIC = "arabic";
	public static final String BENGALI = "bengali";
	public static final String BENGALI_BOLD = "bengalibold";
	public static final String DEVANAGARI = "devanagari";
	public static final String DEVANAGARI_BOLD = "devanagaribold";

	private static final String MAC_DIR = "/Library/Fonts/";
	private static final String LINUX_DIR = "/usr/share/fonts/truetype/";

	// alias, Mac file, Linux file
	private static final String [][] FONTS = {
			{SYMBOLS, "fontawesome-webfont.ttf", "fontawesome-webfont.ttf"},
			{DEFAULT, "Arial Unicode.ttf", "ttf-dejavu/DejaVuSans.ttf"},
			{ARABIC, "NotoNaskhArabic-Regular.ttf", "NotoNaskhArabic-Regular.ttf"},
			{NOTO, "NotoSans-Regular.ttf", "NotoSans-Regular.ttf"},
			{NOTO_BOLD, "NotoSans-Bold.ttf", "NotoSans-Bold.ttf"},
			{BENGALI, "NotoSansBengali-Regular.ttf", "NotoSansBengali-Regular.ttf"},
			{BENGALI_BOLD, "NotoSansBengali-Bold.ttf", "NotoSansBengali-Bold.ttf"},
			{DEVANAGARI, "NotoSansDevanagari-Light.ttf", "NotoSansDevanagari-Light.ttf"},
			{DEVANAGARI_BOLD, "NotoSansDevanagari-Bold.ttf", "NotoSansDevanagari-Bold.ttf"}
	};

	// Fonts given to the html (xmlworker) pipeline, which picks them by family name
	private static final String [] HTML_FONTS = {BENGALI, ARABIC, BENGALI_BOLD, NOTO, NOTO_BOLD,
			DEVANAGARI, DEVANAGARI_BOLD};

	private static boolean registered = false;

	/*
	 * Register the fonts with the FontFactory, once
	 */
	public static synchronized void register() {
		if(registered) {
			return;
		}
		for(String [] f : FONTS) {
			String path = getPath(f);
			if(path != null) {
				try {
					FontFactory.register(path, f[0]);
				} catch (Exception e) {
					log.log(Level.WARNING, "Failed to register font " + path, e);
				}
			}
		}
		registered = true;
	}

	/*
	 * Get a registered font, embedded with unicode encoding
	 */
	public static Font getFont(String alias, float size) {
		register();
		return FontFactory.getFont(alias, BaseFont.IDENTITY_H, BaseFont.EMBEDDED, size);
	}

	/*
	 * Get the font to use for text, depending on the script it is written in
	 */
	public static Font getFontForText(String text, boolean bold, float size) {
		String lang = GeneralUtilityMethods.getLanguage(text);
		String alias;
		if(lang.equals("arabic")) {
			alias = ARABIC;
		} else if(lang.equals("bengali")) {
			alias = bold ? BENGALI_BOLD : BENGALI;
		} else if(lang.equals("devanagari")) {
			alias = bold ? DEVANAGARI_BOLD : DEVANAGARI;
		} else {
			alias = bold ? NOTO_BOLD : NOTO;
		}
		return getFont(alias, size);
	}

	/*
	 * Get a phrase for text that may mix scripts.  Each character is set in the first font that
	 * has a glyph for it.
	 */
	public static Phrase getPhrase(String text, boolean bold, float size) {
		if(text == null) {
			text = "";
		}
		FontSelector selector = new FontSelector();
		selector.addFont(getFont(bold ? NOTO_BOLD : NOTO, size));
		selector.addFont(getFont(ARABIC, size));
		selector.addFont(getFont(bold ? DEVANAGARI_BOLD : DEVANAGARI, size));
		selector.addFont(getFont(bold ? BENGALI_BOLD : BENGALI, size));
		selector.addFont(getFont(DEFAULT, size));
		Phrase p = selector.process(text);
		return p;
	}

	/*
	 * Get a font provider for the html pipeline
	 */
	public static XMLWorkerFontProvider getHtmlFontProvider() {
		XMLWorkerFontProvider fontProvider = new XMLWorkerFontProvider();
		for(String alias : HTML_FONTS) {
			for(String [] f : FONTS) {
				if(f[0].equals(alias)) {
					String path = getPath(f);
					if(path != null) {
						fontProvider.register(path, BaseFont.IDENTITY_H);
					}
				}
			}
		}
		return fontProvider;
	}

	/*
	 * Get the path to a font file for this operating system, null if the file is not there
	 */
	private static String getPath(String [] f) {
		String os = System.getProperty("os.name");
		String path = null;
		if(os.startsWith("Mac")) {
			path = MAC_DIR + f[1];
		} else if(os.indexOf("nix") >= 0 || os.indexOf("nux") >= 0 || os.indexOf("aix") > 0) {
			path = LINUX_DIR + f[2];
		}
		if(path != null && !new File(path).exists()) {
			log.fine("Font not found: " + path);
			path = null;
		}
		return path;
	}
}
