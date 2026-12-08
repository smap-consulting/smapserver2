package org.smap.sdal.mcp.tools;

import java.util.List;
import java.util.Map;

import org.smap.sdal.Utilities.ApplicationException;
import org.smap.sdal.Utilities.Authorise;
import org.smap.sdal.Utilities.GeneralUtilityMethods;
import org.smap.sdal.managers.CaseLinkManager;
import org.smap.sdal.mcp.AbstractMcpTool;
import org.smap.sdal.mcp.MCPScope;
import org.smap.sdal.mcp.McpToolContext;
import org.smap.sdal.model.MCPToolResult;

/*
 * Remove a link between cases
 */
public class CaseLinkRemoveTool extends AbstractMcpTool {

	@Override
	public String getName() {
		return "case_link_remove";
	}

	@Override
	public String getTitle() {
		return "Remove a link between cases";
	}

	@Override
	public String getDescription() {
		return "Removes a link between two cases, by its id from case_links. The link stays in the timeline of both.";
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
		return "case_link_add with the same cases and type";
	}

	@Override
	public List<String> getRequiredGroups() {
		return groups(Authorise.ANALYST, Authorise.ADMIN, Authorise.MANAGE);
	}

	@Override
	public Map<String, Object> getInputSchema() {
		Map<String, Object> schema = schema(
				"link_id", property("integer", "The link's id, from case_links"));
		schema.put("required", new String[] { "link_id" });
		return schema;
	}

	@Override
	public MCPToolResult execute(McpToolContext ctx, Map<String, Object> arguments) throws Exception {
		int id = intArg(arguments, "link_id", 0);
		int oId = GeneralUtilityMethods.getOrganisationId(ctx.sd, ctx.user);
		try {
			new CaseLinkManager(ctx.localisation).remove(ctx.sd, ctx.cResults, oId, id, ctx.user, ctx.timezone);
		} catch (ApplicationException e) {
			return new MCPToolResult(e.getMessage(), true);
		}
		return new MCPToolResult("Link " + id + " removed.");
	}
}
