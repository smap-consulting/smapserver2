package org.smap.sdal.mcp.tools;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.CaseManager;
import org.smap.sdal.managers.RetentionManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpData;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.CMS;
import org.smap.sdal.model.CaseManagementSettings;
import org.smap.sdal.model.MCPToolResult;
import org.smap.sdal.model.RetentionStatus;

/*
 * Set how long a bundle keeps its cases and what happens to them then
 */
public class RetentionSetTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "retention_set";
	}

	@Override
	public String getTitle() {
		return "Set retention";
	}

	@Override
	public String getDescription() {
		return "Sets how many months a survey bundle keeps its cases after they close, and whether they are then deleted or anonymised. Disposal is automatic, "
				+ "daily, and cannot be undone; cases under legal hold are kept. Use retention_get first to see how many "
				+ "cases a change would dispose of, and tell the user. 0 months keeps cases for ever. Only a bundle with a "
				+ "case status question and closed statuses can keep cases for a set time.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.WRITE;
	}

	@Override
	public boolean isMutating() {
		return true;
	}

	@Override
	public String getReversal() {
		return "retention_set with the previous months and action, but cases already disposed of are gone";
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.SECURITY);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"survey_id", property("integer", "A survey of the bundle"),
				"months", property("integer", "Months to keep a case, 0 to keep cases for ever"),
				"action", property("string", "delete or anonymise. anonymise redacts the answers flagged as personal data"));
		schema.put("required", new String[] { "survey_id", "months" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int surveyId = intArg(arguments, "survey_id", 0);
		if(surveyId <= 0 || McpData.surveyById(ctx, surveyId) == null) {
			return new MCPToolResult("No such survey, or you do not have access to it. Use survey_list.", true);
		}
		int months = intArg(arguments, "months", -1);
		String action = stringArg(arguments, "action");
		String groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(ctx.sd, surveyId);
		CaseManager cm = new CaseManager(ctx.localisation);
		CMS cms = cm.getCaseManagementSettings(ctx.sd, groupIdent);
		CaseManagementSettings settings = cms != null && cms.settings != null ? cms.settings : new CaseManagementSettings();

		Map<String, Object> previous = new LinkedHashMap<>();
		previous.put("months", settings.getRetentionMonths());
		previous.put("action", settings.getRetentionAction());

		settings.retentionMonths = months;
		if(action != null && !action.trim().isEmpty()) {
			settings.retentionAction = action.trim();
		}
		try {
			cm.updateSettings(ctx.sd, ctx.user, groupIdent, settings);
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage(), true);
		}

		RetentionStatus s = new RetentionManager(ctx.localisation).getStatus(ctx.sd, ctx.cResults, surveyId, null, null, ctx.timezone);
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("months", s.months);
		data.put("action", s.action);
		data.put("dueNow", s.dueNow);
		data.put("dueSoon", s.dueSoon);
		data.put("previous", previous);
		MCPToolResult result = new MCPToolResult("Saved. " + describe(s));
		result.setStructuredContent(data);
		return result;
	}

	static String describe(RetentionStatus s) {
		StringBuilder t = new StringBuilder();
		if(s.months <= 0) {
			t.append("Cases are kept for ever.");
		} else if(!s.caseStatus) {
			t.append("A retention of ").append(s.months).append(" months is set but nothing is disposed of: the bundle "
				+ "has no case status question and closed statuses. Set them, or set the retention to 0.");
		} else {
			t.append("Cases are ").append(s.action.equals(CaseManagementSettings.RETAIN_ANONYMISE) ? "anonymised" : "deleted")
				.append(" ").append(s.months).append(" months after they close.")
				.append(" Due now: ").append(s.dueNow).append(", within 30 days: ").append(s.dueSoon).append(".");
			if(s.dueNow > 0) {
				t.append(" Cases due now are disposed of at the next daily run, which cannot be undone.");
			}
			if(s.action.equals(CaseManagementSettings.RETAIN_ANONYMISE) && s.piiQuestions == 0) {
				t.append(" No question is flagged as personal data, so anonymising changes nothing.");
			}
		}
		if(s.bundleHeld) {
			t.append(" The bundle is under legal hold, nothing is disposed of while it is.");
		} else if(s.heldCases > 0) {
			t.append(" ").append(s.heldCases).append(" cases under legal hold are kept.");
		}
		if(s.lastDisposedAt != null) {
			t.append(" Last disposal ").append(s.lastDisposedAt).append(": ").append(s.lastCases).append(" cases.");
		}
		return t.toString();
	}
}
