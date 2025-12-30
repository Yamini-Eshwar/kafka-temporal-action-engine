"""LLM-based router for intelligent fallback routing."""

import os
from typing import Dict, Any
from langchain_openai import ChatOpenAI
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.output_parsers import StrOutputParser
import structlog

logger = structlog.get_logger()


class LLMRouter:
    """LLM-based intelligent routing for ambiguous cases (fallback)."""

    def __init__(self, agents_config: Dict[str, Any]):
        """
        Initialize LLM router.

        Args:
            agents_config: Agent configuration from routing_rules.yaml
        """
        openai_api_key = os.getenv("OPENAI_API_KEY")
        if not openai_api_key:
            logger.warning("openai_api_key_not_set", message="LLM routing will not work")

        self.llm = ChatOpenAI(
            model="gpt-4o-mini",  # Fast and cost-effective for routing
            temperature=0,  # Deterministic routing
            api_key=openai_api_key
        )

        self.agents_config = agents_config
        self._build_agent_descriptions()

        logger.info(
            "llm_router_initialized",
            model="gpt-4o-mini",
            agents_count=len(agents_config)
        )

    def _build_agent_descriptions(self):
        """Build human-readable agent descriptions for LLM."""
        self.agent_descriptions = []
        for agent_name, config in self.agents_config.items():
            capabilities = ", ".join(config.get('capabilities', []))
            description = config.get('description', '')
            self.agent_descriptions.append(
                f"- **{agent_name}**: {description} (Capabilities: {capabilities})"
            )

    async def route_with_llm(self, action_data: Dict[str, Any]) -> str:
        """
        Use LLM to determine routing for ambiguous actions.

        Args:
            action_data: Action data dictionary

        Returns:
            agent_name: Name of the selected agent
        """
        action_type = action_data.get('action_type')
        target_system = action_data.get('target_system')
        action_details = action_data.get('action_data', {})

        logger.info(
            "llm_routing_started",
            action_type=action_type,
            target_system=target_system
        )

        # Build prompt
        prompt = ChatPromptTemplate.from_messages([
            ("system", """You are a routing agent for an action processing system.
            Based on the action details provided, determine which specialized agent should handle it.

            Available agents:
            {agent_descriptions}

            Rules:
            1. Respond with ONLY the agent name, nothing else
            2. Choose the most appropriate agent based on the action type and target system
            3. If no agent is clearly suitable, choose the closest match
            4. Valid agent names: {agent_names}

            Examples:
            - Action: send_welcome_letter → letter_agent
            - Action: send_email → email_agent
            - Action: send_otp → sms_agent
            - Action: send_notification → notification_agent
            """),
            ("user", """
            Action Type: {action_type}
            Target System: {target_system}
            Action Details: {action_details}

            Which agent should handle this action?
            """)
        ])

        # Create chain
        chain = prompt | self.llm | StrOutputParser()

        try:
            # Invoke LLM
            result = await chain.ainvoke({
                'agent_descriptions': '\n'.join(self.agent_descriptions),
                'agent_names': ', '.join(self.agents_config.keys()),
                'action_type': action_type,
                'target_system': target_system,
                'action_details': str(action_details)
            })

            agent_name = result.strip().lower()

            # Validate agent name
            if agent_name not in self.agents_config:
                logger.warning(
                    "llm_invalid_agent",
                    agent_name=agent_name,
                    action_type=action_type,
                    message="LLM returned invalid agent, using default"
                )
                # Default to first available agent
                agent_name = next(iter(self.agents_config.keys()))

            logger.info(
                "llm_routing_successful",
                action_type=action_type,
                agent_name=agent_name
            )

            return agent_name

        except Exception as e:
            logger.error(
                "llm_routing_failed",
                action_type=action_type,
                error=str(e)
            )
            # Fallback to first available agent
            return next(iter(self.agents_config.keys()))
