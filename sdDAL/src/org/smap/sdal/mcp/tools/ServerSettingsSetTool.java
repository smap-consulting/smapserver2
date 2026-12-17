package org.smap.sdal.mcp.tools;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.LogManager;
import org.smap.sdal.managers.ServerManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;
import org.smap.sdal.model.ServerData;

/*
 * Change the server's operational limits.
 *
 * A few numbers, and the list of what is absent is the design.
 *
 * **No credentials.**  The settings row holds the mail relay password, the SMS and map keys, the
 * Turnstile secret and a SharePoint private key.  The console's save writes every column from one
 * object, so nudging a rate limit through it would mean sending every credential back - and blanking
 * the ones the caller did not have.  Fifth manager method written to avoid exactly that.
 *
 * **No MCP settings, and that one is not about credentials.**  A client that could set
 * mcp_allow_access could switch on the permission to change permissions and then ask for it.  The
 * switch exists to make that a decision a person takes, so it cannot be reachable from the thing it
 * is meant to hold shut.  Same for mcp_enabled, which is the switch under everything here.
 *
 * **No CSS.**  css_set is in the plan and is not built: it writes a stylesheet served to every
 * console user, which is a way to change what other people see without changing any data, and the
 * only person who would notice is the one who did it.
 *
 * Every one of these applies to everybody on the server, so the answer says what each change does
 * rather than echoing the number back.
 */
public class ServerSettingsSetTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "server_settings_set";
	}

	@Override
	public String getTitle() {
		return "Change server limits";
	}

	@Override
	public String getDescription() {
		return "Changes the server's operational limits, which apply to everybody on it. Keys, passwords, "
				+ "the stylesheet and the MCP settings are console only. Returns the previous values.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.SERVER;
	}

	@Override
	public boolean isMutating() {
		return true;
	}

	@Override
	public String getReversal() {
		return "server_settings_set again with the previous values, which this returns";
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.OWNER);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		return schema(
				"api_rate_per_minute", property("integer",
						"Optional. API requests allowed per minute. 0 means no limit."),
				"api_max_records", property("integer",
						"Optional. Most records one API request returns. 0 means no limit."),
				"password_strength", property("number",
						"Optional. Minimum password entropy in bits - not a score out of five. "
								+ "Around 15 is weak, 40 is reasonable, 60 is strong. 0 switches "
								+ "the check off entirely."),
				"keep_erased_days", property("integer",
						"Optional. Days erased data is kept before it goes for good."),
				"keep_audit_years", property("integer",
						"Optional. Years the audit of erased data is kept: the record of the erasure, "
								+ "case summaries and the history without its content. At least 1."),
				"keep_log_days", property("integer",
						"Optional. Days log entries stay in the log before they are archived, 1 to 3650."),
				"keep_view_log_days", property("integer",
						"Optional. Days views and other routine log entries stay before they are archived, "
								+ "1 to 3650 and no more than keep_log_days."),
				"keep_log_archive_years", property("integer",
						"Optional. Years archived log entries are kept before they are deleted, 0 for ever."),
				"keep_trail_days", property("integer",
						"Optional. Days user trail points are kept, 1 to 3650."),
				"keep_report_days", property("integer",
						"Optional. Days report files sent to the Ingest module are kept, 0 for ever, up to 3650. "
								+ "The record of each upload stays."));
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {

		ServerManager sm = new ServerManager();
		ServerData s = sm.getServer(ctx.sd, ctx.localisation);

		boolean named = false;
		for(String key : new String[] { "api_rate_per_minute", "api_max_records",
				"password_strength", "keep_erased_days", "keep_audit_years", "keep_log_days",
				"keep_view_log_days", "keep_log_archive_years", "keep_trail_days", "keep_report_days" }) {
			if(arguments.get(key) != null) {
				named = true;
				break;
			}
		}
		if(!named) {
			return new MCPToolResult("Name something to change. server_settings_get shows what is "
					+ "set now.", true);
		}

		int rate = intArg(arguments, "api_rate_per_minute", s.ratelimit);
		int maxRecords = intArg(arguments, "api_max_records", s.getMaxRecords());
		int keepDays = intArg(arguments, "keep_erased_days", s.keep_erased_days);
		int keepAuditYears = intArg(arguments, "keep_audit_years", s.keep_audit_years);

		ServerData logKeep = new ServerData();
		logKeep.keep_log_days = intArg(arguments, "keep_log_days", s.keep_log_days);
		logKeep.keep_view_log_days = intArg(arguments, "keep_view_log_days", s.keep_view_log_days);
		logKeep.keep_log_archive_years = intArg(arguments, "keep_log_archive_years", s.keep_log_archive_years);
		logKeep.keep_trail_days = intArg(arguments, "keep_trail_days", s.keep_trail_days);
		logKeep.keep_report_days = intArg(arguments, "keep_report_days", s.keep_report_days);
		String logKeepError = logKeep.checkLogRetention();
		if(logKeepError != null) {
			return new MCPToolResult(ctx.localisation.getString(logKeepError), true);
		}

		Object strengthArg = arguments.get("password_strength");
		double strength = strengthArg instanceof Number
				? ((Number) strengthArg).doubleValue() : s.password_strength;

		if(rate < 0 || maxRecords < 0 || keepDays < 0) {
			return new MCPToolResult("These cannot be negative. Use 0 for no limit.", true);
		}
		if(keepAuditYears < 1 || keepAuditYears > 100) {
			return new MCPToolResult("The audit of erased data is kept for 1 to 100 years.", true);
		}
		/*
		 * Entropy in bits, passed to nbvcxz as a minimum - not a score out of five, which is what it
		 * was first built as and would have refused this server's own setting of 15.  The upper bound
		 * is a sanity check rather than a rule: nothing below it is wrong, but a number above it
		 * would refuse every password anybody could type.
		 */
		if(strength < 0 || strength > 200) {
			return new MCPToolResult("Minimum password entropy is measured in bits. Around 15 is "
					+ "weak, 40 reasonable, 60 strong; above 200 nobody could type a password that "
					+ "passes.", true);
		}
		if(strength == 0 && s.password_strength != 0) {
			return new MCPToolResult("Setting the minimum entropy to 0 switches password strength "
					+ "checking off completely, for everybody. If that is meant, set it in the "
					+ "console where it is presented as the choice it is.", true);
		}
		/*
		 * Refused rather than accepted quietly.  Nothing stops the number being zero, but erased data
		 * kept for no days is a retention policy somebody should choose on purpose, and a caller that
		 * meant to set the API limit and mistyped the field name would otherwise turn it off.
		 */
		if(keepDays == 0 && s.keep_erased_days != 0) {
			return new MCPToolResult("Setting erased data to be kept for 0 days means it goes "
					+ "immediately and cannot be brought back. If that is really the policy, set it "
					+ "in the console where it is presented as one.", true);
		}

		Map<String, Object> previous = new LinkedHashMap<>();
		previous.put("api_rate_per_minute", s.ratelimit);
		previous.put("api_max_records", s.getMaxRecords());
		previous.put("password_strength", s.password_strength);
		previous.put("keep_erased_days", s.keep_erased_days);
		previous.put("keep_audit_years", s.keep_audit_years);
		previous.put("keep_log_days", s.keep_log_days);
		previous.put("keep_view_log_days", s.keep_view_log_days);
		previous.put("keep_log_archive_years", s.keep_log_archive_years);
		previous.put("keep_trail_days", s.keep_trail_days);
		previous.put("keep_report_days", s.keep_report_days);

		sm.updateOperationalLimits(ctx.sd, rate, maxRecords, strength, keepDays, keepAuditYears, ctx.user);
		sm.updateLogRetention(ctx.sd, logKeep, ctx.user);

		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		new LogManager().writeLogOrganisation(ctx.sd, oId, ctx.user, LogManager.SERVER,
				"Server limits changed via MCP", 0);

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("updated", Boolean.TRUE);
		data.put("api_rate_per_minute", rate);
		data.put("api_max_records", maxRecords);
		data.put("password_strength", strength);
		data.put("keep_erased_days", keepDays);
		data.put("keep_audit_years", keepAuditYears);
		data.put("keep_log_days", logKeep.keep_log_days);
		data.put("keep_view_log_days", logKeep.keep_view_log_days);
		data.put("keep_log_archive_years", logKeep.keep_log_archive_years);
		data.put("keep_trail_days", logKeep.keep_trail_days);
		data.put("keep_report_days", logKeep.keep_report_days);
		data.put("previous", previous);

		StringBuilder text = new StringBuilder("Changed, for everybody on this server.");
		if(rate != s.ratelimit) {
			text.append("\n- API rate: ").append(describeLimit(s.ratelimit, "per minute"))
					.append(" to ").append(describeLimit(rate, "per minute"));
		}
		if(maxRecords != s.getMaxRecords()) {
			text.append("\n- API records per request: ")
					.append(describeLimit(s.getMaxRecords(), "records"))
					.append(" to ").append(describeLimit(maxRecords, "records"));
		}
		if(strength != s.password_strength) {
			text.append("\n- minimum password entropy: ").append(s.password_strength)
					.append(" to ").append(strength)
					.append(" bits - existing passwords are not affected, only ones set from now on");
		}
		if(keepDays != s.keep_erased_days) {
			text.append("\n- erased data kept: ").append(s.keep_erased_days).append(" to ")
					.append(keepDays).append(" day(s)");
			if(keepDays < s.keep_erased_days) {
				text.append(" - anything already older than that goes at the next clear out");
			}
		}
		if(keepAuditYears != s.keep_audit_years) {
			text.append("\n- audit of erased data kept: ").append(s.keep_audit_years).append(" to ")
					.append(keepAuditYears).append(" year(s)");
			if(keepAuditYears < s.keep_audit_years) {
				text.append(" - any already older than that is removed at the next clear out");
			}
		}
		appendChange(text, "log entries archived after", s.keep_log_days, logKeep.keep_log_days, "day(s)");
		appendChange(text, "views and routine log entries archived after", s.keep_view_log_days,
				logKeep.keep_view_log_days, "day(s)");
		if(logKeep.keep_log_archive_years != s.keep_log_archive_years) {
			text.append("\n- archived log entries kept: ").append(describeYears(s.keep_log_archive_years))
					.append(" to ").append(describeYears(logKeep.keep_log_archive_years));
			if(logKeep.keep_log_archive_years > 0 && (s.keep_log_archive_years == 0
					|| logKeep.keep_log_archive_years < s.keep_log_archive_years)) {
				text.append(" - any already older than that are deleted at the next daily run");
			}
		}
		appendChange(text, "user trail points kept", s.keep_trail_days, logKeep.keep_trail_days, "day(s)");
		if(logKeep.keep_report_days != s.keep_report_days) {
			text.append("\n- report files kept: ").append(describeDays(s.keep_report_days))
					.append(" to ").append(describeDays(logKeep.keep_report_days));
			if(logKeep.keep_report_days > 0 && (s.keep_report_days == 0
					|| logKeep.keep_report_days < s.keep_report_days)) {
				text.append(" - any already older than that are deleted at the next daily run");
			}
		}
		text.append("\n\nKeys, passwords, the stylesheet and the MCP settings are unchanged and "
				+ "cannot be changed from here.");

		MCPToolResult result = new MCPToolResult(text.toString());
		result.setStructuredContent(data);
		return result;
	}

	private void appendChange(StringBuilder text, String what, int from, int to, String unit) {
		if(from != to) {
			text.append("\n- ").append(what).append(": ").append(from).append(" to ").append(to).append(" ")
					.append(unit);
		}
	}

	private String describeYears(int years) {
		return years == 0 ? "for ever" : years + " year(s)";
	}

	private String describeDays(int days) {
		return days == 0 ? "for ever" : days + " day(s)";
	}

	private String describeLimit(int v, String unit) {
		return v == 0 ? "no limit" : v + " " + unit;
	}
}
