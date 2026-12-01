import lxml.etree as ET


def serialize_mixed_content(
    node: ET.Element, milestone_tags: tuple = ("g", "certainty")
) -> str:
    """
    Serialize the mixed content of `node` to a plain string, preserving
    milestone elements (e.g. tei:g) as inline tokens that carry their
    attributes, so information like @ref is not silently dropped.

    Regular child elements (non-milestone) are recursed into and their
    text content is inlined as well.
    """
    parts: list[str] = []
    if node.text:
        parts.append(node.text)
    for child in node:
        tag = ET.QName(child).localname
        if tag in milestone_tags:
            attrs = " ".join(
                f'{k.split("}}")[-1]}="{v}"' for k, v in child.attrib.items()
            )
            token = f"<{tag} {attrs}/>".strip()
            parts.append(f"{token}")
        else:
            parts.append(serialize_mixed_content(child, milestone_tags))
        if child.tail:
            parts.append(child.tail)
    text = "".join(parts)
    # collapse whitespace introduced by inline tokens/newlines
    text = " ".join(text.split())
    return text


def node_to_json(node: ET.Element, limit_to: str | None = None) -> dict:
    """Convert a node and its selected children to a JSON-compatible dict.

    Args:
        node: The XML element to convert.
        limit_to: An XPath expression evaluated relative to ``node``. When
            set, matching nodes provide the text and child fields. When
            omitted, the full node provides the text and direct children are
            included.

    Returns:
        A dictionary containing the node's text and attributes, plus the
        selected children grouped by tag and attributes.
    """
    children = (
        node.xpath(limit_to, namespaces={"tei": "http://www.tei-c.org/ns/1.0"})
        if limit_to is not None
        else node
    )
    text = (
        " ".join(serialize_mixed_content(child) for child in children)
        if limit_to is not None
        else serialize_mixed_content(node)
    )
    item = {"text": text}
    for attr_name, attr_value in node.attrib.items():
        item[attr_name.split("}")[-1]] = attr_value
    for child in children:
        tag_name = child.tag.split("}")[-1]
        if child.attrib:
            attributes = "__".join(
                f"{attr_name.split('}')[-1]}_{attr_value}"
                for attr_name, attr_value in sorted(child.attrib.items())
            )
            tag_name = f"{tag_name}__{attributes}"
        item.setdefault(tag_name, []).append(serialize_mixed_content(child))
    return item
