//! Comparator index for the Flink ranks whose comparator does not define a total order.
//!
//! A comparison involving NaN can tie two different keys. Which key is found then depends on the
//! search path, so the insertion and removal rotations must match the JVM's `TreeMap`.

use std::cmp::Ordering;

const NONE: usize = usize::MAX;

#[derive(Clone)]
struct Node<K, V> {
    key: K,
    value: V,
    parent: usize,
    children: [usize; 2],
    red: bool,
}

#[derive(Clone)]
pub(super) struct FlinkTree<K, V> {
    root: usize,
    nodes: Vec<Option<Node<K, V>>>,
    vacant: Vec<usize>,
}

impl<K, V> Default for FlinkTree<K, V> {
    fn default() -> Self {
        Self {
            root: NONE,
            nodes: Vec::new(),
            vacant: Vec::new(),
        }
    }
}

impl<K, V> FlinkTree<K, V> {
    fn node(&self, index: usize) -> &Node<K, V> {
        self.nodes[index].as_ref().unwrap()
    }

    fn change(&mut self, index: usize) -> &mut Node<K, V> {
        self.nodes[index].as_mut().unwrap()
    }

    fn child(&self, index: usize, side: usize) -> usize {
        if index == NONE {
            NONE
        } else {
            self.node(index).children[side]
        }
    }

    fn red(&self, index: usize) -> bool {
        index != NONE && self.node(index).red
    }

    fn color(&mut self, index: usize, red: bool) {
        if index != NONE {
            self.change(index).red = red;
        }
    }

    fn parent(&mut self, index: usize, parent: usize) {
        if index != NONE {
            self.change(index).parent = parent;
        }
    }

    fn side(&self, parent: usize, index: usize) -> usize {
        usize::from(self.child(parent, 0) != index)
    }

    fn replace_child(&mut self, parent: usize, old: usize, new: usize) {
        if parent == NONE {
            self.root = new;
        } else {
            let side = self.side(parent, old);
            self.change(parent).children[side] = new;
        }
        self.parent(new, parent);
    }

    fn rotate(&mut self, root: usize, raised_side: usize) {
        let raised = self.child(root, raised_side);
        let moved = self.child(raised, raised_side ^ 1);
        let parent = self.node(root).parent;
        self.change(root).children[raised_side] = moved;
        self.parent(moved, root);
        self.replace_child(parent, root, raised);
        self.change(raised).children[raised_side ^ 1] = root;
        self.parent(root, raised);
    }

    fn edge(&self, mut index: usize, side: usize) -> usize {
        while self.child(index, side) != NONE {
            index = self.child(index, side);
        }
        index
    }

    fn next(&self, mut index: usize) -> usize {
        let right = self.child(index, 1);
        if right != NONE {
            return self.edge(right, 0);
        }
        let mut parent = self.node(index).parent;
        while parent != NONE && self.child(parent, 1) == index {
            index = parent;
            parent = self.node(parent).parent;
        }
        parent
    }

    pub(super) fn len(&self) -> usize {
        self.nodes.len() - self.vacant.len()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        let mut index = self.edge(self.root, 0);
        std::iter::from_fn(move || {
            if index == NONE {
                return None;
            }
            let node = self.node(index);
            index = self.next(index);
            Some((&node.key, &node.value))
        })
    }

    fn find(&self, key: &K, cmp: impl Fn(&K, &K) -> Ordering) -> usize {
        let mut index = self.root;
        while index != NONE {
            let node = self.node(index);
            match cmp(key, &node.key) {
                Ordering::Equal => return index,
                order => index = node.children[usize::from(order.is_gt())],
            }
        }
        NONE
    }

    pub(super) fn get(&self, key: &K, cmp: impl Fn(&K, &K) -> Ordering) -> Option<&V> {
        let index = self.find(key, cmp);
        (index != NONE).then(|| &self.node(index).value)
    }

    pub(super) fn get_mut(&mut self, key: &K, cmp: impl Fn(&K, &K) -> Ordering) -> Option<&mut V> {
        let index = self.find(key, cmp);
        (index != NONE).then(|| &mut self.change(index).value)
    }

    pub(super) fn get_or_insert_default(
        &mut self,
        key: K,
        cmp: impl Fn(&K, &K) -> Ordering,
    ) -> &mut V
    where
        V: Default,
    {
        let mut index = self.find(&key, &cmp);
        if index == NONE {
            index = self.put_entry(key, V::default(), cmp).0;
        }
        &mut self.change(index).value
    }

    pub(super) fn last(&self) -> Option<(&K, &V)> {
        let index = self.edge(self.root, 1);
        (index != NONE).then(|| {
            let node = self.node(index);
            (&node.key, &node.value)
        })
    }

    pub(super) fn last_mut(&mut self) -> Option<(&K, &mut V)> {
        let index = self.edge(self.root, 1);
        (index != NONE).then(|| {
            let node = self.change(index);
            (&node.key, &mut node.value)
        })
    }

    pub(super) fn put(&mut self, key: K, value: V, cmp: impl Fn(&K, &K) -> Ordering) -> Option<V> {
        self.put_entry(key, value, cmp).1
    }

    fn put_entry(
        &mut self,
        key: K,
        value: V,
        cmp: impl Fn(&K, &K) -> Ordering,
    ) -> (usize, Option<V>) {
        let mut parent = NONE;
        let mut side = 0;
        let mut index = self.root;
        while index != NONE {
            let node = self.node(index);
            match cmp(&key, &node.key) {
                Ordering::Equal => {
                    return (
                        index,
                        Some(std::mem::replace(&mut self.change(index).value, value)),
                    )
                }
                order => side = usize::from(order.is_gt()),
            }
            parent = index;
            index = node.children[side];
        }
        let node = Node {
            key,
            value,
            parent,
            children: [NONE; 2],
            red: true,
        };
        index = if let Some(slot) = self.vacant.pop() {
            self.nodes[slot] = Some(node);
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(node));
            slot
        };
        if parent == NONE {
            self.root = index;
        } else {
            self.change(parent).children[side] = index;
        }
        self.fix_insert(index);
        (index, None)
    }

    fn fix_insert(&mut self, mut index: usize) {
        while self.red(self.node(index).parent) {
            let mut parent = self.node(index).parent;
            let grand = self.node(parent).parent;
            let side = self.side(grand, parent);
            let uncle = self.child(grand, side ^ 1);
            if self.red(uncle) {
                self.color(parent, false);
                self.color(uncle, false);
                self.color(grand, true);
                index = grand;
            } else {
                if self.side(parent, index) != side {
                    self.rotate(parent, side ^ 1);
                    parent = index;
                }
                self.color(parent, false);
                self.color(grand, true);
                self.rotate(grand, side);
                break;
            }
        }
        self.color(self.root, false);
    }

    pub(super) fn remove(&mut self, key: &K, cmp: impl Fn(&K, &K) -> Ordering) -> Option<V> {
        let index = self.find(key, cmp);
        (index != NONE).then(|| self.remove_at(index))
    }

    pub(super) fn remove_ordered(&mut self, ordinal: usize) {
        let mut index = self.edge(self.root, 0);
        for _ in 0..ordinal {
            index = self.next(index);
        }
        self.remove_at(index);
    }

    pub(super) fn index_bytes(&self) -> usize {
        self.nodes.capacity() * std::mem::size_of::<Option<Node<K, V>>>()
            + self.vacant.capacity() * std::mem::size_of::<usize>()
    }

    fn remove_at(&mut self, mut index: usize) -> V {
        if self.child(index, 0) != NONE && self.child(index, 1) != NONE {
            let successor = self.next(index);
            // Preserve the original node's links and color when replacing its payload.
            let mut next = self.nodes[successor].take().unwrap();
            let target = self.change(index);
            std::mem::swap(&mut target.key, &mut next.key);
            std::mem::swap(&mut target.value, &mut next.value);
            self.nodes[successor] = Some(next);
            index = successor;
        }
        let node = self.node(index);
        let replacement = if node.children[0] != NONE {
            node.children[0]
        } else {
            node.children[1]
        };
        let black = !node.red;
        let parent = node.parent;
        if replacement != NONE {
            self.replace_child(parent, index, replacement);
            if black {
                self.fix_remove(replacement);
            }
        } else {
            if black && parent != NONE {
                self.fix_remove(index);
            }
            // A black leaf serves as the temporary child during repair.
            self.replace_child(self.node(index).parent, index, NONE);
        }
        self.vacant.push(index);
        self.nodes[index].take().unwrap().value
    }

    fn fix_remove(&mut self, mut index: usize) {
        while index != self.root && !self.red(index) {
            let parent = self.node(index).parent;
            let side = self.side(parent, index);
            let other = side ^ 1;
            let mut sibling = self.child(parent, other);
            if self.red(sibling) {
                self.color(sibling, false);
                self.color(parent, true);
                self.rotate(parent, other);
                sibling = self.child(parent, other);
            }
            if !self.red(self.child(sibling, side)) && !self.red(self.child(sibling, other)) {
                self.color(sibling, true);
                index = parent;
                continue;
            }
            if !self.red(self.child(sibling, other)) {
                self.color(self.child(sibling, side), false);
                self.color(sibling, true);
                self.rotate(sibling, side);
                sibling = self.child(parent, other);
            }
            self.color(sibling, self.red(parent));
            self.color(parent, false);
            self.color(self.child(sibling, other), false);
            self.rotate(parent, other);
            break;
        }
        self.color(index, false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_and_remove_match_jdk_tree_map_with_nontransitive_ties() {
        // The expected trace was recorded by running these same operations on java.util.TreeMap.
        // Key 99 models NaN comparing equal to every number.
        let compare = |a: &i32, b: &i32| {
            if *a == 99 || *b == 99 {
                Ordering::Equal
            } else {
                a.cmp(b)
            }
        };
        assert_eq!(
            tree_trace(37, 700, compare, |seed| {
                let key = ((seed >> 12) % 30) as i32;
                if key == 29 {
                    (99, 99)
                } else {
                    (key, 99)
                }
            }),
            -1890249105,
        );
    }

    #[test]
    fn compound_floating_order_matches_jdk_tree_map() {
        let scores = [
            f64::NAN,
            0.0,
            -0.0,
            2.0,
            -1.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.0,
            4.0,
            -4.0,
            f64::from_bits(1),
        ];
        let compare = |a: &i32, b: &i32| {
            let (a_null, b_null) = (*a % 13 == 0, *b % 13 == 0);
            b_null
                .cmp(&a_null)
                .then_with(|| {
                    if a_null || b_null {
                        Ordering::Equal
                    } else {
                        scores[*a as usize % scores.len()]
                            .partial_cmp(&scores[*b as usize % scores.len()])
                            .unwrap_or(Ordering::Equal)
                    }
                })
                .then_with(|| (b % 7).cmp(&(a % 7)))
        };
        assert_eq!(
            tree_trace(21231, 2400, compare, |seed| (
                ((seed >> 12) % 125) as i32,
                (seed >> 25) as i32
            )),
            1893994350,
        );
    }

    fn tree_trace(
        mut seed: u32,
        steps: i32,
        compare: impl Copy + Fn(&i32, &i32) -> Ordering,
        keys: impl Fn(u32) -> (i32, i32),
    ) -> i32 {
        let mut tree = FlinkTree::default();
        let mut trace = 17i32;
        for step in 0..steps {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            let (key, probe) = keys(seed);
            let previous = if seed & 128 == 0 {
                tree.remove(&key, compare)
            } else {
                tree.put(key, step, compare)
            };
            let mut record = |value| trace = trace.wrapping_mul(31).wrapping_add(value);
            record(previous.unwrap_or(-1));
            record(tree.len() as i32);
            record(tree.get(&probe, compare).copied().unwrap_or(-1));
            for (&key, &value) in tree.iter() {
                record(key);
                record(value);
            }
        }
        trace
    }
}
