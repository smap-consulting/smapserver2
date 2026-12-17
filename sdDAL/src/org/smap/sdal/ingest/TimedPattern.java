package org.smap.sdal.ingest;

/*
This file is part of SMAP.

SMAP is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

SMAP is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with SMAP.  If not, see <http://www.gnu.org/licenses/>.
*/

import java.util.HashMap;
import java.util.HashSet;
import java.util.regex.Pattern;

/*
 * The patterns of a mapping, each given a time limit when it is tried against a value.  A pattern that runs out of
 * time is not tried again by the same instance, so one slow pattern costs at most one time limit per file.
 */
public class TimedPattern {

	public static final long LIMIT_MILLIS = 200;

	/*
	 * A pattern took longer than the limit
	 */
	public static class TooSlowException extends RuntimeException {
		private static final long serialVersionUID = 1L;
	}

	private final HashMap<String, Pattern> compiled = new HashMap<> ();
	private final HashSet<String> slow = new HashSet<> ();

	public boolean find(String regex, int flags, String value) {
		return matcher(regex, flags, value).find();
	}

	public boolean matches(String regex, int flags, String value) {
		return matcher(regex, flags, value).matches();
	}

	private java.util.regex.Matcher matcher(String regex, int flags, String value) {
		String key = flags + ":" + regex;
		if(slow.contains(key)) {
			throw new TooSlowException();
		}
		Pattern p = compiled.computeIfAbsent(key, k -> Pattern.compile(regex, flags));
		return p.matcher(new Limited(value, System.currentTimeMillis() + LIMIT_MILLIS, () -> slow.add(key)));
	}

	/*
	 * The value, which stops the match when the time is up.  The regex engine reads characters through charAt
	 * as it works, so a check there ends a match however it backtracks.
	 */
	private static class Limited implements CharSequence {
		private final CharSequence s;
		private final long deadline;
		private final Runnable onTimeout;
		private int count = 0;

		Limited(CharSequence s, long deadline, Runnable onTimeout) {
			this.s = s;
			this.deadline = deadline;
			this.onTimeout = onTimeout;
		}

		@Override
		public char charAt(int index) {
			if((++count & 0x3FF) == 0 && System.currentTimeMillis() > deadline) {
				onTimeout.run();
				throw new TooSlowException();
			}
			return s.charAt(index);
		}

		@Override
		public int length() {
			return s.length();
		}

		@Override
		public CharSequence subSequence(int start, int end) {
			return new Limited(s.subSequence(start, end), deadline, onTimeout);
		}

		@Override
		public String toString() {
			return s.toString();
		}
	}
}
