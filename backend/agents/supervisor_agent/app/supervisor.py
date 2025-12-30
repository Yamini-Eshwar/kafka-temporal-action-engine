"""Supervisor agent with hybrid routing (rule-based + LLM fallback)."""

from typing import Dict, Any
import structlog

from .routing_rules import RuleBasedRouter
from .llm_router import LLMRouter

logger = structlog.get_logger()


class SupervisorAgent:
    """
    Hybrid routing supervisor using rules (primary) and LLM (fallback).

    Routing strategy:
    1. Try rule-based routing first (fast, < 1ms)
    2. If no match, fall back to LLM routing (flexible, ~100-500ms)
    """

    def __init__(self, rules_file: str | None = None):
        """
        Initialize Supervisor Agent.

        Args:
            rules_file: Optional path to routing rules YAML
        """
        # Initialize rule-based router (primary)
        self.rule_router = RuleBasedRouter(rules_file)

        # Initialize LLM router (fallback)
        self.llm_router = LLMRouter(self.rule_router.agents)

        logger.info(
            "supervisor_initialized",
            rule_mappings=len(self.rule_router.action_mappings),
            agents=len(self.rule_router.agents)
        )

    async def route_action(self, action_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Route action to appropriate specialized agent.

        Args:
            action_data: Action data dictionary

        Returns:
            Dict with agent_name, agent_url, and routing_method
        """
        action_type = action_data.get('action_type')
        action_id = action_data.get('id')

        logger.info(
            "routing_action",
            action_id=action_id,
            action_type=action_type
        )

        # Step 1: Try rule-based routing (fast path)
        agent_name = self.rule_router.get_agent_for_action(action_type)

        if agent_name:
            routing_method = "rule-based"
            logger.info(
                "rule_based_routing",
                action_id=action_id,
                action_type=action_type,
                agent_name=agent_name
            )
        else:
            # Step 2: Fall back to LLM routing
            routing_method = "llm-based"
            logger.info(
                "falling_back_to_llm",
                action_id=action_id,
                action_type=action_type
            )
            agent_name = await self.llm_router.route_with_llm(action_data)

        # Get agent URL from registry
        agent_url = self.rule_router.get_agent_url(agent_name)

        if not agent_url:
            error_msg = f"No URL found for agent: {agent_name}"
            logger.error(
                "agent_url_not_found",
                action_id=action_id,
                agent_name=agent_name
            )
            return {
                'status': 'failed',
                'error': error_msg
            }

        # Get agent capabilities
        capabilities = self.rule_router.get_agent_capabilities(agent_name)

        result = {
            'agent_name': agent_name,
            'agent_url': agent_url,
            'routing_method': routing_method,
            'capabilities': capabilities
        }

        logger.info(
            "routing_successful",
            action_id=action_id,
            action_type=action_type,
            agent_name=agent_name,
            routing_method=routing_method
        )

        return result

    def get_agent_status(self) -> Dict[str, Any]:
        """
        Get status of all registered agents.

        Returns:
            Dict with agent statuses
        """
        return {
            'agents': {
                name: {
                    'url': config.get('url'),
                    'capabilities': config.get('capabilities'),
                    'description': config.get('description')
                }
                for name, config in self.rule_router.agents.items()
            },
            'routing_rules': {
                'direct_mappings': len(self.rule_router.action_mappings),
                'pattern_mappings': len(self.rule_router.pattern_mappings)
            }
        }
