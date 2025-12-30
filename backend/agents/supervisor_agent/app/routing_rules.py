"""Rule-based router for fast, deterministic routing."""

import re
from pathlib import Path
import yaml
import structlog

logger = structlog.get_logger()


class RuleBasedRouter:
    """Configuration-driven rule-based routing (primary, fast path)."""

    def __init__(self, rules_file: str | None = None):
        """
        Initialize rule-based router.

        Args:
            rules_file: Path to routing rules YAML file
        """
        if rules_file is None:
            rules_file = Path(__file__).parent.parent / "routing_rules.yaml"

        with open(rules_file, 'r') as f:
            self.config = yaml.safe_load(f)

        self.action_mappings = self.config.get('action_mappings', {})
        self.pattern_mappings = self.config.get('pattern_mappings', {})
        self.agents = self.config.get('agents', {})

        logger.info(
            "rule_router_initialized",
            direct_mappings=len(self.action_mappings),
            pattern_mappings=len(self.pattern_mappings),
            agents=len(self.agents)
        )

    def get_agent_for_action(self, action_type: str) -> str | None:
        """
        Get agent name for action type using rules.

        Args:
            action_type: Action type string

        Returns:
            agent_name or None if no match
        """
        # Try direct mapping first (O(1) lookup)
        if action_type in self.action_mappings:
            agent_name = self.action_mappings[action_type]
            logger.info(
                "direct_mapping_match",
                action_type=action_type,
                agent_name=agent_name
            )
            return agent_name

        # Try pattern matching
        for pattern, agent_name in self.pattern_mappings.items():
            if self._matches_pattern(action_type, pattern):
                logger.info(
                    "pattern_mapping_match",
                    action_type=action_type,
                    pattern=pattern,
                    agent_name=agent_name
                )
                return agent_name

        logger.info(
            "no_rule_match",
            action_type=action_type
        )
        return None

    def _matches_pattern(self, action_type: str, pattern: str) -> bool:
        """
        Match action type against regex pattern.

        Args:
            action_type: Action type string
            pattern: Regex pattern

        Returns:
            True if matches, False otherwise
        """
        try:
            return bool(re.match(pattern, action_type))
        except re.error as e:
            logger.error(
                "pattern_match_error",
                pattern=pattern,
                error=str(e)
            )
            return False

    def get_agent_url(self, agent_name: str) -> str | None:
        """
        Get agent URL from registry.

        Args:
            agent_name: Name of the agent

        Returns:
            agent_url or None if not found
        """
        agent_config = self.agents.get(agent_name)
        if agent_config:
            return agent_config.get('url')
        return None

    def get_agent_capabilities(self, agent_name: str) -> list:
        """
        Get agent capabilities.

        Args:
            agent_name: Name of the agent

        Returns:
            List of capabilities
        """
        agent_config = self.agents.get(agent_name)
        if agent_config:
            return agent_config.get('capabilities', [])
        return []
