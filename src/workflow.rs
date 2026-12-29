use serde::{Serialize, Serializer};
use serde_json::{Map, Value};

use crate::error::WorkflowError;
use crate::json::node_cmp;

/// A workflow in ComfyUI's API format: a map from node id to `{"class_type": ..., "inputs": {...}}`.
///
/// Get one from ComfyUI with **Workflow > Export (API)**. The regular save format (with `nodes` and `links`
/// arrays) is for the editor and the server won't run it; [`Workflow::parse`] rejects it with a hint.
///
/// Integers up to `u64::MAX` keep their exact value, so 64-bit seeds survive a round trip.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Workflow {
    nodes: Map<String, Value>,
}

impl Workflow {
    /// Parses an API-format workflow.
    pub fn parse(data: impl AsRef<[u8]>) -> Result<Self, WorkflowError> {
        let v: Value = serde_json::from_slice(data.as_ref()).map_err(WorkflowError::InvalidJson)?;
        Self::from_value(v)
    }

    /// Checks an already parsed value.
    pub fn from_value(v: Value) -> Result<Self, WorkflowError> {
        let Value::Object(m) = v else {
            return Err(WorkflowError::NotAnObject);
        };
        if matches!(m.get("nodes"), Some(Value::Array(_))) && m.contains_key("links") {
            return Err(WorkflowError::EditorFormat);
        }
        for (id, node) in &m {
            if !matches!(node.get("class_type"), Some(Value::String(_))) {
                return Err(WorkflowError::MissingClass(id.clone()));
            }
        }
        Ok(Workflow { nodes: m })
    }

    /// The node ids, numeric ids in number order.
    pub fn node_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.nodes.keys().cloned().collect();
        ids.sort_by(|a, b| node_cmp(a, b));
        ids
    }

    /// The `class_type` of a node.
    pub fn class_type(&self, node_id: &str) -> Option<&str> {
        self.nodes.get(node_id)?.get("class_type")?.as_str()
    }

    /// The title the editor showed for a node (`_meta.title`), if the export kept it.
    pub fn title(&self, node_id: &str) -> Option<&str> {
        self.nodes
            .get(node_id)?
            .get("_meta")?
            .get("title")?
            .as_str()
    }

    /// One input value of a node. Links to other nodes show up as `["nodeId", outputIndex]` arrays.
    pub fn input(&self, node_id: &str, name: &str) -> Option<&Value> {
        self.nodes.get(node_id)?.get("inputs")?.get(name)
    }

    /// Ids of nodes with this `class_type`, for example `KSampler` or `SaveImage`.
    pub fn nodes_of_class(&self, class_type: &str) -> Vec<String> {
        self.node_ids()
            .into_iter()
            .filter(|id| self.class_type(id) == Some(class_type))
            .collect()
    }

    /// Ids of nodes with this editor title.
    pub fn nodes_titled(&self, title: &str) -> Vec<String> {
        self.node_ids()
            .into_iter()
            .filter(|id| self.title(id) == Some(title))
            .collect()
    }

    /// Sets one input of one node. Fails if the node doesn't exist.
    pub fn set(
        &mut self,
        node_id: &str,
        name: &str,
        value: impl Serialize,
    ) -> Result<&mut Self, WorkflowError> {
        let v = serde_json::to_value(value).map_err(WorkflowError::BadValue)?;
        let node = self
            .nodes
            .get_mut(node_id)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| WorkflowError::NoSuchNode(node_id.to_string()))?;
        let inputs = node
            .entry("inputs")
            .or_insert_with(|| Value::Object(Map::new()));
        if !inputs.is_object() {
            *inputs = Value::Object(Map::new());
        }
        if let Some(m) = inputs.as_object_mut() {
            m.insert(name.to_string(), v);
        }
        Ok(self)
    }

    /// [`Workflow::set`] that takes and returns the workflow, for chaining.
    pub fn with(
        mut self,
        node_id: &str,
        name: &str,
        value: impl Serialize,
    ) -> Result<Self, WorkflowError> {
        self.set(node_id, name, value)?;
        Ok(self)
    }

    /// The workflow as JSON, the object sent as `prompt`.
    pub fn as_map(&self) -> &Map<String, Value> {
        &self.nodes
    }
}

impl Serialize for Workflow {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.nodes.serialize(s)
    }
}

impl<'de> serde::Deserialize<'de> for Workflow {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let v = Value::deserialize(d)?;
        Workflow::from_value(v).map_err(serde::de::Error::custom)
    }
}

impl std::str::FromStr for Workflow {
    type Err = WorkflowError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Workflow::parse(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: &str = r#"{
        "3": {"class_type": "KSampler", "inputs": {"seed": 1, "model": ["4", 0]}, "_meta": {"title": "Sampler"}},
        "10": {"class_type": "SaveImage", "inputs": {"filename_prefix": "x"}},
        "4": {"class_type": "CheckpointLoaderSimple", "inputs": {}}
    }"#;

    #[test]
    fn parse_and_lookup() {
        let w = Workflow::parse(W).unwrap();
        assert_eq!(w.node_ids(), ["3", "4", "10"]);
        assert_eq!(w.class_type("3"), Some("KSampler"));
        assert_eq!(w.title("3"), Some("Sampler"));
        assert_eq!(w.title("4"), None);
        assert_eq!(w.nodes_of_class("SaveImage"), ["10"]);
        assert_eq!(w.nodes_titled("Sampler"), ["3"]);
        assert_eq!(w.input("3", "model").unwrap()[0], "4");
    }

    #[test]
    fn set_keeps_big_seeds() {
        let w = Workflow::parse(W).unwrap();
        let w2 = w
            .clone()
            .with("3", "seed", u64::MAX)
            .unwrap()
            .with("10", "filename_prefix", "out")
            .unwrap();
        assert_eq!(w.input("3", "seed").unwrap(), 1);
        let text = serde_json::to_string(&w2).unwrap();
        assert!(text.contains("18446744073709551615"), "{text}");
        let back = Workflow::parse(&text).unwrap();
        assert_eq!(back.input("3", "seed").unwrap().as_u64(), Some(u64::MAX));
        let mut w3 = w.clone();
        assert!(matches!(
            w3.set("99", "x", 1),
            Err(WorkflowError::NoSuchNode(_))
        ));
    }

    #[test]
    fn rejects() {
        assert!(matches!(
            Workflow::parse("[]"),
            Err(WorkflowError::NotAnObject)
        ));
        assert!(matches!(
            Workflow::parse(r#"{"nodes": [], "links": []}"#),
            Err(WorkflowError::EditorFormat)
        ));
        assert!(matches!(
            Workflow::parse(r#"{"1": {"inputs": {}}}"#),
            Err(WorkflowError::MissingClass(_))
        ));
        assert!(matches!(
            Workflow::parse("{} x"),
            Err(WorkflowError::InvalidJson(_))
        ));
        let w: Workflow = r#"{"1": {"class_type": "A"}}"#.parse().unwrap();
        assert_eq!(w.node_ids(), ["1"]);
    }
}
