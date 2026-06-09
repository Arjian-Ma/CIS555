package cis5550.tools;

/**
 * Lightweight suffix-based stemmer shared by indexer and search frontend.
 */
public final class Stemmer {

	private Stemmer() {
	}

	public static String stem(String word) {
		if (word == null) {
			return "";
		}

		if (word.length() < 4) return word;

		// Remove common suffixes
		if (word.endsWith("ing") && word.length() > 5) {
			return word.substring(0, word.length() - 3);
		}
		if (word.endsWith("ed") && word.length() > 4) {
			return word.substring(0, word.length() - 2);
		}
		if (word.endsWith("ies") && word.length() > 5) {
			return word.substring(0, word.length() - 3) + "y";
		}
		if (word.endsWith("es") && word.length() > 4) {
			return word.substring(0, word.length() - 2);
		}
		if (word.endsWith("s") && !word.endsWith("ss") && !word.endsWith("us") && word.length() > 3) {
			return word.substring(0, word.length() - 1);
		}
		if (word.endsWith("ly") && word.length() > 5) {
			return word.substring(0, word.length() - 2);
		}
		if (word.endsWith("tion") && word.length() > 6) {
			return word.substring(0, word.length() - 4) + "e";
		}
		if (word.endsWith("sion") && word.length() > 6) {
			return word.substring(0, word.length() - 4) + "e";
		}
		if (word.endsWith("ment") && word.length() > 6) {
			return word.substring(0, word.length() - 4);
		}
		if (word.endsWith("ness") && word.length() > 6) {
			return word.substring(0, word.length() - 4);
		}
		if (word.endsWith("er") && word.length() > 4) {
			return word.substring(0, word.length() - 2);
		}
		if (word.endsWith("est") && word.length() > 5) {
			return word.substring(0, word.length() - 3);
		}

		return word;
	}
}

