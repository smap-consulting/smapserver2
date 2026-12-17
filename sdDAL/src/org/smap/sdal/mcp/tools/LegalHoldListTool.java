package org.smap.sdal.mcp.tools;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.LegalHoldManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpData;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.LegalHold;
import org.smap.sdal.model.MCPToolResult;

/*
 * The legal holds of the organisation: on whole bundles, or on single cases
 */
public class LegalHoldListTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "legal_hold_list";
	}

	@Override
	public String getTitle() {
		return "List legal holds";
	}

	@Override
	public String getDescription() {
		return "Legal holds on bundles or single cases. While a hold is in place its data cannot be erased, "
				+ "its results deleted or a case redacted. Current holds only unless released is true.";
	}

	@Override
	public String getRequiredScope() {
		return MCPScope.READ;
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.SECURITY, Authorise.ORG);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		return schema(
				"survey_id", property("integer", "Optional. Only the holds on this survey's bundle"),
				"released", property("boolean", "Optional. Include holds that have been released"));
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int surveyId = intArg(arguments, "survey_id", 0);
		String groupIdent = null;
		if(surveyId > 0) {
			if(McpData.surveyById(ctx, surveyId) == null) {
				return new MCPToolResult("No such survey, or you do not have access to it.", true);
			}
			groupIdent = GeneralUtilityMethods.getGroupSurveyIdent(ctx.sd, surveyId);
		}
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		ArrayList<LegalHold> holds = new LegalHoldManager(ctx.localisation)
				.getHolds(ctx.sd, oId, groupIdent, boolArg(arguments, "released", false), ctx.timezone);

		StringBuilder text = new StringBuilder();
		if(holds.isEmpty()) {
			text.append("No legal holds.");
		}
		for(LegalHold h : holds) {
			text.append("\n- ").append(h.id).append(": ").append(h.thread == null ? "bundle " : "case " + h.thread + " of ")
				.append(text(h.bundleName)).append(", placed by ").append(text(h.placedBy)).append(" at ").append(h.placedAt)
				.append(" - ").append(text(h.reason));
			if(h.releasedAt != null) {
				text.append(" (released by ").append(text(h.releasedBy)).append(" at ").append(h.releasedAt).append(")");
			}
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("holds", holds);
		MCPToolResult result = new MCPToolResult(text.toString().trim());
		result.setStructuredContent(data);
		return result;
	}
}
