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
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;

/*
 * Release a legal hold.  The record of the hold is kept.
 */
public class LegalHoldReleaseTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "legal_hold_release";
	}

	@Override
	public String getTitle() {
		return "Release a legal hold";
	}

	@Override
	public String getDescription() {
		return "Releases a legal hold, from legal_hold_list. The data can then be erased, deleted or redacted "
				+ "as usual, including automatic erasure of a deleted survey. Security managers only.";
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
		return "legal_hold_set places a new hold";
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.SECURITY);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"hold_id", property("integer", "The hold, from legal_hold_list"),
				"reason", property("string", "Optional. Why it is released"));
		schema.put("required", new String[] { "hold_id" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int id = intArg(arguments, "hold_id", 0);
		String reason = stringArg(arguments, "reason");
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		try {
			new LegalHoldManager(ctx.localisation).release(ctx.sd, ctx.cResults, oId, id,
					reason == null ? null : reason.trim(), ctx.user);
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage(), true);
		}
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("released", id);
		MCPToolResult result = new MCPToolResult("Legal hold " + id + " released.");
		result.setStructuredContent(data);
		return result;
	}
}
