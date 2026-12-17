package org.smap.sdal.mcp.tools;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.LegalHoldManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpData;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;

/*
 * Place a legal hold on a survey's bundle, or on one case of it
 */
public class LegalHoldSetTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "legal_hold_set";
	}

	@Override
	public String getTitle() {
		return "Place a legal hold";
	}

	@Override
	public String getDescription() {
		return "Places a legal hold on a survey's bundle, or on one case when instance_id is given. While held "
				+ "its data cannot be erased, its results deleted or a case redacted; edits still work. Security "
				+ "managers only.";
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
		return "legal_hold_release";
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.SECURITY);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"survey_id", property("integer", "A survey of the bundle"),
				"instance_id", property("string", "Optional. Any version of the case's record, to hold only that case"),
				"reason", property("string", "Why it is held, such as the matter it is held for"));
		schema.put("required", new String[] { "survey_id", "reason" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int surveyId = intArg(arguments, "survey_id", 0);
		if(surveyId <= 0 || McpData.surveyById(ctx, surveyId) == null) {
			return new MCPToolResult("No such survey, or you do not have access to it. Use survey_list.", true);
		}
		String instanceId = stringArg(arguments, "instance_id");
		String reason = stringArg(arguments, "reason");
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		LegalHoldManager lhm = new LegalHoldManager(ctx.localisation);
		int id;
		try {
			if(instanceId != null && !instanceId.trim().isEmpty()) {
				id = lhm.placeCase(ctx.sd, ctx.cResults, oId, surveyId, instanceId.trim(), reason == null ? null : reason.trim(), ctx.user);
			} else {
				id = lhm.placeBundle(ctx.sd, oId, surveyId, reason == null ? null : reason.trim(), ctx.user);
			}
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage(), true);
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("id", id);
		MCPToolResult result = new MCPToolResult("Legal hold " + id + " placed on "
				+ (instanceId != null && !instanceId.trim().isEmpty() ? "the case" : "the bundle")
				+ ". Release it with legal_hold_release.");
		result.setStructuredContent(data);
		return result;
	}
}
