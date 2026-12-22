use air::{DefaultResolver, Location, Resolver, Secret};
use air::inbox::{Inbox, RequestType};
use air::names::secp256k1::SecretKey;
use crate::Client;
use futures_util::{stream::FuturesUnordered, StreamExt};

use std::{collections::HashSet, future::Future, pin::Pin, sync::Arc, time::Duration};

use air::live::{Air, Contract, Id, Instance, Name};

pub struct ContractDelivery;

impl ContractDelivery {
    pub fn mailbox(token: Id) -> Secret {
        let key = SecretKey::from_array(*Id::hash(&("CHK.Invitation.Mailbox.v1", token))).unwrap();
        serde_json::from_value(serde_json::json!({
            "name": key.public_key().to_string(), "temporary": key, "path": [],
        })).unwrap()
    }

    pub async fn publish<C: Contract>(mut instance: Instance<C>, publisher: Name, token: Id) {
        while instance.confirmed().is_none() {instance.next().await;}
        let mailbox = ContractDelivery::mailbox(token);
        instance.share(mailbox.name());
        let id = instance.id();
        ContractDelivery::discover::<C>(ContractDelivery::connect().await, publisher, mailbox,
            move |location| Id::hash(location) == id).await;
    }

    pub async fn receive_contract<C: Contract>(air: Air, sender: Name, token: Id, id: Id) -> Instance<C> {
        if let Some(instance) = air.instances::<C>().list().remove(&id) {return instance;}
        let delivery = async {
            ContractDelivery::receive_from::<C>(air.clone(), ContractDelivery::connect().await, sender,
                ContractDelivery::mailbox(token), move |location| Id::hash(location) == id).await
        };
        tokio::select! {
            instance = ContractDelivery::observed::<C>(&air, id) => instance,
            instance = delivery => instance,
        }
    }

    pub async fn connect() -> Arc<Client> {
        let identity = DefaultResolver::default().resolve(Name::orange_me(), None).await;
        let mut delay = Duration::from_millis(250);
        let mut connection = Client::new((*identity).clone(), "wss").await;
        while let Err(error) = &connection {
            log::warn!("Shared invitation connection failed: {error}");
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(10));
            connection = Client::new((*identity).clone(), "wss").await;
        }
        Arc::new(connection.unwrap())
    }

    pub async fn receive_from<C: Contract>(
        air: Air, client: Arc<Client>, sender: Name, mailbox: Secret,
        accepts: impl Fn(&Location) -> bool + Send + 'static,
    ) -> Instance<C> {
        let location = ContractDelivery::discover::<C>(
            client.clone(), sender, mailbox.clone(), accepts,
        ).await;
        ContractDelivery::receive_location::<C>(air, client, mailbox, location).await
    }

    pub async fn receive_location<C: Contract>(air: Air, client: Arc<Client>, sender: Secret, location: Location) -> Instance<C> {
        let id = Id::hash(&location);
        if let Some(instance) = air.instances::<C>().list().remove(&id) {return instance;}
        tokio::select! {
            instance = ContractDelivery::observed::<C>(&air, id) => instance,
            _ = ContractDelivery::relay(client, sender, air.me(), location) => {
                ContractDelivery::observed::<C>(&air, id).await
            }
        }
    }

    pub async fn observed<C: Contract>(air: &Air, id: Id) -> Instance<C> {
        let mut instances = air.instances::<C>();
        while !instances.list().contains_key(&id) {instances.next().await;}
        instances.list().remove(&id).unwrap()
    }

    pub async fn discover<C: Contract>(
        client: Arc<Client>, sender: Name, mailbox: Secret,
        accepts: impl Fn(&Location) -> bool + Send + 'static,
    ) -> Location {
        let mut resolver = DefaultResolver::default();
        let mut inbox = Inbox::new(mailbox.clone()).unwrap();
        inbox.process_notification(&mut resolver, sender).await;
        let route = RequestType::Channel(sender);
        let request = inbox.requests().remove(&route).unwrap();
        let mut responses = client.send(request).await;
        let mut seen = HashSet::new();
        let mut candidates: FuturesUnordered<Pin<Box<dyn Future<Output = Option<Location>> + Send>>> = FuturesUnordered::new();
        let mut discovered = None;
        while discovered.is_none() {
            tokio::select! {
                response = responses.recv(), if candidates.len() < 8 => {
                    let response = response.expect("Shared invitation discovery transport stopped");
                    if let Some((_, location)) = inbox.response(&mut resolver, route, response).await
                        && location.server == Name::orange_me()
                        && location.contract == C::id() && accepts(&location) && seen.insert(location)
                    {
                        candidates.push(Box::pin(ContractDelivery::authenticate::<C>(
                            client.clone(), mailbox.clone(), location,
                        )));
                    }
                    if let Some(request) = inbox.requests().remove(&route) {
                        responses = client.send(request).await;
                    }
                }
                candidate = candidates.next(), if !candidates.is_empty() => {
                    discovered = candidate.flatten();
                }
            }
        }
        discovered.unwrap()
    }

    pub async fn authenticate<C: Contract>(
        client: Arc<Client>, mailbox: Secret, location: Location,
    ) -> Option<Location> {
        let mut instance = air::Instance::<C>::receive(mailbox, location).unwrap();
        let responses = client.send(instance.start()).await;
        let response = responses.recv().await.expect("Shared invitation verification transport stopped");
        instance.response(&mut DefaultResolver::default(), response).await;
        // Publishers confirm initialization before advertising a location; an empty first record is invalid.
        instance.confirmed().is_some().then_some(location)
    }

    pub async fn relay(client: Arc<Client>, mailbox: Secret, recipient: Name, location: Location) {
        let mut resolver = DefaultResolver::default();
        let mut inbox = Inbox::new(mailbox).unwrap();
        inbox.send(&mut resolver, recipient, location).await;
        let mut pending = FuturesUnordered::new();
        while let Some((route, response)) = {
            for (route, request) in inbox.requests().into_iter().filter(|(route, _)| {
                matches!(route, RequestType::Channel(name) | RequestType::Notifying(name)
                    if *name == recipient)
            }) {
                let client = client.clone();
                pending.push(Box::pin(async move {
                    let responses = client.send(request).await;
                    (route, responses.recv().await.expect("Shared invitation relay transport stopped"))
                }));
            }
            pending.next().await
        } {
            inbox.response(&mut resolver, route, response).await;
        }
    }
}

