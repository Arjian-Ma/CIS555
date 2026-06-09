package cis5550.tools;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Centralized stop words list shared by indexer and search frontend.
 */
public final class StopWords {

    private static final Set<String> WORDS = Collections.unmodifiableSet(new HashSet<>(java.util.Arrays.asList(
        "a", "an", "and", "are", "as", "at", "be", "by", "for",
        "from", "has", "he", "in", "is", "it", "its", "of", "on",
        "that", "the", "to", "was", "will", "with", "not", "do"
    )));

    private StopWords() {
    }

    /**
     * Check if a word is a stop word.
     *
     * @param word the word to check (lowercase)
     * @return true if the word is a stop word
     */
    public static boolean isStopWord(String word) {
        if (word == null || word.isEmpty()) {
            return true;
        }
        return WORDS.contains(word.toLowerCase());
    }

    /**
     * Get the set of all stop words.
     *
     * @return unmodifiable set of stop words
     */
    public static Set<String> getWords() {
        return WORDS;
    }
}
