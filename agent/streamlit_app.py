import streamlit as st
import json
import asyncio
import os
import plotly.graph_objects as go
from agent import create_agent_components, invoke_agent
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

st.title("AgentGateway - Unified Analytics Assistant")

# MCP Server Configuration
with st.sidebar:
    st.header("MCP Server Configuration")
    
    # Initialize session state for config
    if "mcp_config" not in st.session_state:
        st.session_state.mcp_config = {
            "url": os.getenv("MCP_SERVER_URL", ""),
            "client_id": os.getenv("CLIENT_ID", ""),
            "client_secret": os.getenv("CLIENT_SECRET", ""),
            "token_url": os.getenv("TOKEN_URL", "")
        }
    
    mcp_url = st.text_input("MCP Server URL", 
                            value=st.session_state.mcp_config.get("url", ""),
                            placeholder="https://your-gateway.com",
                            key="mcp_url_input")
    client_id = st.text_input("Client ID", 
                              value=st.session_state.mcp_config.get("client_id", ""),
                              type="password",
                              key="client_id_input")
    client_secret = st.text_input("Client Secret", 
                                  value=st.session_state.mcp_config.get("client_secret", ""),
                                  type="password",
                                  key="client_secret_input")
    token_url = st.text_input("Token URL", 
                              value=st.session_state.mcp_config.get("token_url", ""),
                              placeholder="https://auth.example.com/token",
                              key="token_url_input")
    
    # Update config when any field changes
    st.session_state.mcp_config = {
        "url": mcp_url,
        "client_id": client_id,
        "client_secret": client_secret,
        "token_url": token_url
    }
    
    st.divider()
    
    st.header("Example Queries")
    st.markdown("""
    **Fraud Analysis:**
    - Show me customers with both payment fraud and high return rates
    
    **Reporting:**
    - Based on this data, create a fraud investigation executive report
    
    **Product Insights:**
    - I need the total value of returned goods across all customers
    
    **Policy Questions:**
    - What's our return window policy on Electronics?
    """)

# Initialize session state
if "messages" not in st.session_state:
    st.session_state.messages = []
if "mcp_tools" not in st.session_state:
    st.session_state.mcp_tools = []
if "mcp_client" not in st.session_state:
    st.session_state.mcp_client = None

# Create agent when MCP config is provided
if mcp_url and client_id and client_secret and token_url and st.session_state.mcp_client is None:
    try:
        st.session_state.mcp_tools, st.session_state.mcp_client = create_agent_components(mcp_url, client_id, client_secret, token_url)
        st.sidebar.success(f"✅ Connected - {len(st.session_state.mcp_tools)} MCP tools loaded")
    except Exception as e:
        st.sidebar.error(f"❌ Connection failed: {str(e)}")

# Display MCP tools in main area if connected
if st.session_state.mcp_tools:
    with st.expander("🔧 MCP Tools Available", expanded=False):
        # Create scrollable container
        tools_html = "<div style='max-height: 400px; overflow-y: auto; padding: 10px;'>"
        for tool in st.session_state.mcp_tools:
            tools_html += f"<p><strong>{tool.tool_name}</strong></p>"
            if hasattr(tool, 'description'):
                tools_html += f"<p style='color: gray; font-size: 0.9em;'>{tool.description}</p>"
            tools_html += "<hr>"
        tools_html += "</div>"
        st.markdown(tools_html, unsafe_allow_html=True)

# Display chat messages
for message in st.session_state.messages:
    with st.chat_message(message["role"]):
        st.markdown(message["content"])

# Chat input
if prompt := st.chat_input("Ask about fraud patterns, transactions, or policies..."):
    if st.session_state.mcp_client is None:
        st.error("Please configure MCP server settings in the sidebar first.")
    else:
        st.session_state.messages.append({"role": "user", "content": prompt})
        with st.chat_message("user"):
            st.markdown(prompt)
        
        with st.chat_message("assistant"):
            with st.spinner("Analyzing..."):
                # Invoke agent within MCP client context
                result = asyncio.run(invoke_agent(st.session_state.mcp_client, st.session_state.mcp_tools, prompt))
                
                # Get final response text
                response = ""
                if hasattr(result, 'message'):
                    if isinstance(result.message, dict) and 'content' in result.message:
                        for content_block in result.message['content']:
                            if isinstance(content_block, dict) and content_block.get('type') == 'text':
                                response += content_block.get('text', '')
                    elif hasattr(result.message, 'content'):
                        for content_block in result.message.content:
                            if hasattr(content_block, 'type') and content_block.type == 'text':
                                response += content_block.text
                
                if not response:
                    response = result.content if hasattr(result, 'content') else str(result)
                
                st.markdown(response)
                st.session_state.messages.append({"role": "assistant", "content": response})
