package org.smap.sdal.Utilities;

import java.security.SecureRandom;

/*
 * Universally Unique Lexicographically Sortable Identifier
 * 48 bit time in milliseconds then 80 random bits, as 26 characters of Crockford's base 32
 */
public class Ulid {

	private static final char[] ENCODING = "0123456789ABCDEFGHJKMNPQRSTVWXYZ".toCharArray();
	private static final SecureRandom random = new SecureRandom();

	public static String next() {
		return next(System.currentTimeMillis());
	}

	static String next(long time) {
		char[] out = new char[26];

		// Time, 10 characters of 5 bits, most significant first
		for(int i = 9; i >= 0; i--) {
			out[i] = ENCODING[(int) (time & 0x1F)];
			time >>>= 5;
		}

		// Randomness, 16 characters of 5 bits
		byte[] bytes = new byte[10];
		random.nextBytes(bytes);
		long hi = 0;
		long lo = 0;
		for(int i = 0; i < 5; i++) {
			hi = (hi << 8) | (bytes[i] & 0xFF);
			lo = (lo << 8) | (bytes[i + 5] & 0xFF);
		}
		for(int i = 17; i >= 10; i--) {
			out[i] = ENCODING[(int) (hi & 0x1F)];
			hi >>>= 5;
		}
		for(int i = 25; i >= 18; i--) {
			out[i] = ENCODING[(int) (lo & 0x1F)];
			lo >>>= 5;
		}
		return new String(out);
	}
}
